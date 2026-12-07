#include "Tree.h"

#include "lock/bench/client.h"
#include "lock/bench/exclusive_baselines.h"
#include "lock/config.h"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <fstream>
#include <map>
#include <memory>
#include <numeric>
#include <random>
#include <set>
#include <stdexcept>

namespace {

using Clock = std::chrono::steady_clock;
using lock::Kind;
using lock::NodeId;
using lock::rdma::Completion;
using lock::rdma::CompletionKind;
using lock::rdma::Transport;
using DecLock = lock::exclusive::Client<lock::exclusive::Protocol::DecLock>;

constexpr auto control_timeout = std::chrono::seconds(60);

struct Settings {
    std::string backend, workload;
    size_t updates;
    unsigned writer, writer_count;
    std::vector<NodeId> replicas;
    lock::rdma::Config net;
    lock::ClientConfig client;
    bool memory;
};

bool native(const std::string& name) { return name == "native" || name == "native-split"; }

Settings settings(const lock::Options& opt) {
    Settings s{};
    s.backend = opt.require("backend");
    s.workload = opt.get("workload", "hot");
    s.updates = opt.number("updates", 100'000);
    const auto writer = opt.number("writer", 0);
    const auto writer_count = opt.number("writer-count", 2);
    s.memory = opt.number("memory", 0) == 1;
    if ((s.workload != "hot" && s.workload != "uniform" && s.workload != "zipf") ||
        !s.updates || s.updates > 10'000'000 ||
        writer_count < 2 || writer_count > MAX_MACHINE || writer >= writer_count)
        throw std::invalid_argument("invalid Sherman workload");
    s.writer = writer;
    s.writer_count = writer_count;
    if (native(s.backend)) return s;

    const auto self = opt.number("node-id", 0);
    const auto port = opt.number("tcp-port", 18515);
    const auto ib_port = opt.number("ib-port", 1);
    if (!self || self > 255 || !port || port > 65535 || !ib_port || ib_port > 255)
        throw std::invalid_argument("invalid Sherman transport endpoint");
    s.net.self = static_cast<NodeId>(self);
    s.net.tcp_port = port;
    s.net.ib_port = ib_port;
    s.net.device = opt.get("device");
    s.net.peers = lock::rdma::parse_peers(opt.require("peers"));
    for (const auto &id : opt.list("replicas")) {
        const auto value = std::stoul(id);
        if (!value || value > 255) throw std::invalid_argument("invalid replica ID");
        s.replicas.push_back(static_cast<NodeId>(value));
    }
    if (s.backend == "declock") {
        if (s.replicas.size() != 1 || s.net.peers.size() != s.writer_count + 1 ||
            (s.memory != (self == s.replicas.front())))
            throw std::invalid_argument("DecLock peer list must contain the memory node and all writers");
        s.net.atomic_memory_node = s.replicas.front();
        s.net.read_atomic_depth = 4;
        return s;
    }
    if (s.memory || s.replicas.size() != 3 || s.net.peers.size() != s.writer_count + 3)
        throw std::invalid_argument("expected three external lock servers and all writers");
    auto& client = s.client;
    client.backend = lock::parse_backend(s.backend == "hamu" ? "handoff" : s.backend);
    client.self = s.net.self;
    client.replicas = s.replicas;
    client.external_work = true;
    client.lock_count = s.workload == "hot" ? 1 : 64;
    client.mu_lanes = client.backend == lock::Backend::Cas ? 1 : 2;
    s.net.replication_lanes = client.mu_lanes;
    if (client.backend != lock::Backend::Cas)
        s.net.client_lane_peers = {s.replicas.front()};
    if (s.backend == "hamu") {
        client.deadline = lock::handoff_deadline_options(opt);
        if (!client.deadline.enabled())
            throw std::invalid_argument("HaMu requires fixed lease arguments");
        client.leader_only_markers = true;
        client.marker_batch = 16;
        client.batch_release_acks = true;
        s.net.client_lane_peers.push_back(s.replicas[1]);
        s.net.recover_disconnects = true;
    }
    return s;
}

template<class Handler>
void wait_events(Transport& net, std::vector<Completion>& events, Handler handle) {
    const auto timeout = Clock::now() + control_timeout;
    bool done = false;
    while (!done) {
        if (Clock::now() >= timeout) throw std::runtime_error("Sherman lock wait timed out");
        net.poll_into(events);
        for (const auto& event : events) done = handle(event) || done;
    }
}

void declock_memory(const Settings& s) {
    Transport net(s.net);
    net.connect();
    std::vector<Completion> events;
    events.reserve(64);
    for (const auto kind : {Kind::Ready, Kind::Stop}) {
        std::set<NodeId> arrived;
        wait_events(net, events, [&](const Completion& e) {
            if (e.kind == CompletionKind::Send) return false;
            if (e.kind != CompletionKind::Receive || e.message.sender != e.peer ||
                lock::message_kind(e.message) != kind || !arrived.insert(e.peer).second)
                throw std::runtime_error("invalid DecLock memory barrier");
            return arrived.size() == s.writer_count;
        });
        for (const auto peer : arrived)
            net.send(peer, lock::message(kind, s.net.self), kind == Kind::Stop ? 2 : 1);
    }
    size_t sent = 0;
    wait_events(net, events, [&](const Completion& e) {
        if (e.kind != CompletionKind::Send)
            throw std::runtime_error("unexpected DecLock barrier completion");
        return e.work_id == 2 && ++sent == s.writer_count;
    });
}

class ExternalLock {
public:
    explicit ExternalLock(const Settings& s) : settings_(s) {
        events_.reserve(64);
        if (native(s.backend)) return;
        net_ = std::make_unique<Transport>(s.net);
        net_->connect();
        if (s.backend == "declock") {
            using namespace lock::exclusive;
            declock_ = std::make_unique<DecLock>(*net_, s.replicas.front(), 1,
                                                Layout(Protocol::DecLock, s.writer_count),
                                                0, 1, true);
            barrier(Kind::Ready);
        } else {
            replicated_ = std::make_unique<lock::ClientEngine>(*net_, s.client);
            replicated_->start_external();
        }
    }

    void acquire(lock::LockId key) {
        if (replicated_) replicated_->acquire_external(key);
        if (declock_) {
            declock_->submit(0, key, Clock::now());
            wait_events(*net_, events_, [&](const Completion& e) {
                declock_->handle(e);
                return declock_->owns(0);
            });
        }
    }

    void release() {
        if (replicated_) replicated_->release_external();
        if (declock_) {
            declock_->release_external(0);
            wait_events(*net_, events_, [&](const Completion& e) {
                declock_->handle(e);
                return declock_->active() == 0;
            });
            declock_->clear_finished();
        }
    }

    void stop() {
        if (replicated_) replicated_->stop_external();
        if (declock_) barrier(Kind::Stop);
    }

private:
    void barrier(Kind kind) {
        const auto memory = settings_.replicas.front();
        net_->send(memory, lock::message(kind, settings_.net.self));
        wait_events(*net_, events_, [&](const Completion& e) {
            if (e.kind == CompletionKind::Send) return false;
            if (e.kind != CompletionKind::Receive || e.peer != memory ||
                e.message.sender != memory || lock::message_kind(e.message) != kind)
                throw std::runtime_error("invalid DecLock client barrier");
            return true;
        });
    }

    const Settings& settings_;
    std::vector<Completion> events_;
    std::unique_ptr<Transport> net_;
    std::unique_ptr<lock::ClientEngine> replicated_;
    std::unique_ptr<DecLock> declock_;
};

std::vector<size_t> stream(const Settings& s, size_t leaves, unsigned writer) {
    std::mt19937 random(0x83e7 + writer);
    std::vector<double> cumulative;
    double total = 0;
    for (size_t i = 0; i < leaves; ++i) {
        total += s.workload == "zipf" ? std::pow(i + 1, -0.99) : 1;
        cumulative.push_back(total);
    }
    std::vector<size_t> picks;
    picks.reserve(s.updates);
    for (size_t i = 0; i < s.updates; ++i) {
        const auto draw = std::generate_canonical<double, 32>(random) * total;
        picks.push_back(std::upper_bound(cumulative.begin(), cumulative.end(), draw) -
                        cumulative.begin());
    }
    return picks;
}

void writer(const Settings& s) {
    const bool hot = s.workload == "hot";
    DSM& dsm = *DSM::getInstance(DSMConfig(CacheConfig(1), s.writer_count, 1));
    dsm.registerThread();
    if (dsm.getMyNodeID() != s.writer)
        throw std::runtime_error("unexpected Sherman DSM placement");
    const Key keys = hot ? 1 : 1024;
    std::unique_ptr<Tree> fixture;
    if (s.writer == 0) {
        fixture = std::make_unique<Tree>(&dsm);
        for (Key key = 1; key <= keys; ++key) fixture->insert(key, 1);
    }
    dsm.barrier("sherman-preloaded");
    if (!fixture) fixture = std::make_unique<Tree>(&dsm);
    Tree& tree = *fixture;

    std::map<uint64_t, size_t> leaf_ids;
    std::vector<GlobalAddress> leaves;
    std::vector<Key> representatives;
    std::set<uint64_t> stripes;
    uint64_t fingerprint = 14695981039346656037ull;
    for (Key key = 1; key <= keys; ++key) {
        auto leaf = tree.trial_leaf(key, !hot);
        const uint64_t address = leaf.val;
        const auto [entry, fresh] = leaf_ids.emplace(address, leaves.size());
        if (leaf.nodeID != 0) throw std::runtime_error("Sherman data escaped DSM node zero");
        if (fresh) {
            leaves.push_back(leaf);
            representatives.push_back(key);
            if (!stripes.insert(tree.trial_lock_stripe(leaf)).second)
                throw std::runtime_error("native lock stripes collide");
        }
        fingerprint = (fingerprint ^ leaf.val) * 1099511628211ull;
        fingerprint = (fingerprint ^ entry->second) * 1099511628211ull;
    }
    if (leaves.size() != (hot ? 1 : 37))
        throw std::runtime_error("unexpected number of Sherman leaves");

    std::vector<Value> expected(keys + 1, 1);
    const auto picks = stream(s, leaves.size(), s.writer);
    for (const auto id : picks) ++expected[representatives[id]];
    for (unsigned rank = 0; rank < s.writer_count; ++rank) {
        if (rank == s.writer) continue;
        for (const auto id : stream(s, leaves.size(), rank))
            ++expected[representatives[id]];
    }

    std::vector<int64_t> samples(s.updates);
    ExternalLock lock(s);
    size_t current = 0;
    const std::function<void()> acquire = [&] { lock.acquire(current); };
    const std::function<void()> release = [&] { lock.release(); };
    dsm.barrier("sherman-start");
    const auto start = Clock::now();
    for (size_t i = 0; i < picks.size(); ++i) {
        const auto begin = Clock::now();
        current = picks[i];
        const auto key = representatives[current];
        const auto leaf = hot ? leaves[current] : tree.trial_leaf(key, true);
        if (leaf != leaves[current])
            throw std::runtime_error("Sherman leaf mapping changed during measurement");
        tree.trial_increment(leaf, key, native(s.backend), s.backend == "native-split",
                             acquire, release);
        samples[i] = std::chrono::duration_cast<std::chrono::nanoseconds>(
            Clock::now() - begin).count();
    }
    const auto elapsed = std::chrono::duration_cast<std::chrono::nanoseconds>(
        Clock::now() - start).count();
    lock.stop();
    dsm.barrier("sherman-finished");
    Value final_sum = 0;
    for (Key key = 1; key <= keys; ++key) {
        Value value{};
        if (!tree.search(key, value) || value != expected[key])
            throw std::runtime_error("incorrect final Sherman value for key " + std::to_string(key));
        final_sum += value;
    }
    std::ofstream output("samples.csv");
    output << "update_ns\n";
    for (const auto ns : samples) output << ns << '\n';
    output.close();
    if (!output) throw std::runtime_error("write Sherman latency samples failed");
    std::cout << "SHERMAN_OK " << s.writer << ' ' << s.updates << ' ' << elapsed << ' '
              << leaves.size() << ' ' << fingerprint << ' ' << final_sum << std::endl;
    dsm.barrier("sherman-verified");
}

}

int main(int argc, char** argv) {
    try {
        const auto s = settings(lock::Options(argc, argv));
        if (s.memory) declock_memory(s);
        else writer(s);
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "SHERMAN_ERROR " << e.what() << '\n';
        return 1;
    }
}
