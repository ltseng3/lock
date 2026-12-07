#include "Tree.h"
#include "local_cohorts.h"
#include "update_slots.h"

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
constexpr size_t sweep_locks = 1024;
constexpr Key sweep_keys = 10'000;
constexpr uint32_t zipf_permutation_seed = 0x5c5a83;

struct Settings {
    std::string backend, workload;
    size_t updates, slots, cohort_cap;
    unsigned writer, writer_count;
    unsigned update_percent;
    std::vector<NodeId> replicas;
    lock::rdma::Config net;
    lock::ClientConfig client;
    bool memory, key_sweep, shuffled_ranks;
};

bool native(const std::string& name) { return name == "native" || name == "native-split"; }

Settings settings(const lock::Options& opt) {
    Settings s{};
    s.backend = opt.require("backend");
    s.workload = opt.get("workload", "hot");
    s.updates = opt.number("updates", 100'000);
    s.slots = opt.number("outstanding-per-client", 1);
    s.cohort_cap = opt.number("cohort-cap", 0);
    s.key_sweep = opt.number("key-sweep", 0) == 1;
    const auto rank_order = opt.get("zipf-rank-order", "sequential");
    if (rank_order != "sequential" && (rank_order != "shuffled" || !s.key_sweep))
        throw std::invalid_argument("shuffled Zipf ranks require the Sherman key sweep");
    s.shuffled_ranks = rank_order == "shuffled";
    const auto update_percent = opt.number("update-percent", 100);
    const auto writer = opt.number("writer", 0);
    const auto writer_count = opt.number("writer-count", 2);
    s.memory = opt.number("memory", 0) == 1;
    if ((s.workload != "hot" && s.workload != "uniform" && s.workload != "zipf") ||
        !s.updates || s.updates > 10'000'000 ||
        !s.slots || s.slots > define::kMaxCoro || s.slots > s.updates ||
        writer_count < 2 || writer_count > MAX_MACHINE || writer >= writer_count)
        throw std::invalid_argument("invalid Sherman workload");
    s.writer = writer;
    s.writer_count = writer_count;
    if ((!s.key_sweep && update_percent != 100) ||
        (s.key_sweep && (s.workload != "zipf" ||
         (update_percent != 100 && update_percent != 50 && update_percent != 5))))
        throw std::invalid_argument("invalid Sherman operation mix");
    s.update_percent = update_percent;
    if (s.cohort_cap > sherman_trial::max_cohort_cap ||
        (s.cohort_cap && s.backend != "hamu" && s.backend != "declock"))
        throw std::invalid_argument("Sherman cohort cap must be 0..16 and requires HaMu or DecLock");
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
    s.net.receive_depth = std::max<size_t>(128, 2 * s.slots);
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
    client.outstanding = s.slots;
    client.lock_count = s.key_sweep ? sweep_locks : s.workload == "hot" ? 1 : 64;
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
        if (s.key_sweep) {
            s.net.atomic_memory_node = s.replicas.front();
            s.net.read_atomic_depth = 4;
        }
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
            declock_ = std::make_unique<DecLock>(*net_, s.replicas.front(), s.slots,
                                                Layout(Protocol::DecLock, s.writer_count * s.slots),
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

    void submit(size_t slot, lock::LockId key) {
        if (replicated_) replicated_->submit_external(slot, key);
        if (declock_) declock_->submit(slot, key, Clock::now());
    }

    bool owns(size_t slot) const {
        return replicated_ ? replicated_->external_owned(slot) : declock_->owns(slot);
    }

    bool idle(size_t slot) const {
        return replicated_ ? replicated_->external_idle(slot) : declock_->idle(slot);
    }

    void enter(size_t slot) {
        if (replicated_) replicated_->enter_external(slot);
    }

    bool can_borrow(size_t slot) const {
        return !replicated_ || replicated_->can_borrow_external(slot);
    }

    void finish(size_t slot) {
        if (replicated_) replicated_->finish_external(slot);
        if (declock_) declock_->release_external(slot);
    }

    void poll() {
        if (replicated_) replicated_->poll_external();
        if (declock_) {
            net_->poll_into(events_);
            for (const auto& event : events_) declock_->handle(event);
            declock_->drain_local();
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

using sherman_trial::LockWait;

struct Operation {
    Key key;
    bool update;
};

struct Placement {
    GlobalAddress leaf;
    lock::LockId lock;
};

std::vector<Operation> operation_stream(const Settings& s, const std::vector<Key>& rank_keys,
                                        unsigned writer) {
    const auto picks = stream(s, rank_keys.size(), writer);
    std::vector<uint8_t> updates(s.updates);
    std::fill_n(updates.begin(), s.updates * s.update_percent / 100, 1);
    if (s.update_percent != 100) {
        std::mt19937 rng(0xa27c ^ writer);
        std::shuffle(updates.begin(), updates.end(), rng);
    }
    std::vector<Operation> operations;
    operations.reserve(picks.size());
    for (size_t i = 0; i < picks.size(); ++i)
        operations.push_back({rank_keys[picks[i]], updates[i] != 0});
    return operations;
}

int64_t run_operations(const Settings& s, DSM& dsm, Tree& tree, ExternalLock& lock,
                       const std::vector<Operation>& operations, const std::vector<Placement>& placement,
                       const std::vector<Value>& expected, size_t locks, std::vector<int64_t>& samples,
                       size_t& borrowed) {
    const bool hot = s.workload == "hot";
    const bool use_native = native(s.backend);
    auto run_slot = [&](auto& adapter, size_t slot, CoroContext* context, auto&& wait) {
        size_t current = 0;
        const std::function<void()> acquire = [&] {
            if (context) {
                adapter.submit(slot, current);
                wait(LockWait::Acquire);
                adapter.enter(slot);
            } else {
                lock.acquire(current);
            }
        };
        const std::function<void()> release = [&] {
            if (context) {
                adapter.finish(slot);
                wait(LockWait::Release);
            } else {
                lock.release();
            }
        };
        for (size_t i = slot; i < operations.size(); i += s.slots) {
            const auto begin = Clock::now();
            const auto [key, update] = operations[i];
            if (update) {
                const auto& target = placement[key];
                current = target.lock;
                const auto leaf = hot ? target.leaf : tree.trial_leaf(key, true, context);
                if (leaf != target.leaf)
                    throw std::runtime_error("Sherman leaf mapping changed during measurement");
                tree.trial_increment(leaf, key, use_native, s.backend == "native-split",
                                     acquire, release, context);
            } else {
                // A search can encounter an entry while its version is
                // changing. Retry a transient miss for these preloaded keys.
                Value value{};
                for (unsigned retries = 0; !tree.search(key, value, context, slot); ++retries)
                    if (retries == 63) throw std::runtime_error("Sherman search repeatedly missed a preloaded key");
                if (!value || value > expected[key])
                    throw std::runtime_error("Sherman search returned an invalid value");
            }
            samples[i] = std::chrono::duration_cast<std::chrono::nanoseconds>(
                Clock::now() - begin).count();
        }
    };
    auto measure = [&](auto&& run) {
        dsm.barrier("sherman-start");
        const auto start = Clock::now();
        run();
        return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - start).count();
    };
    if (s.slots == 1 && !s.cohort_cap) {
        return measure([&] { run_slot(lock, 0, nullptr, [](LockWait) {}); });
    }

    auto run_concurrent = [&](auto& adapter) {
        return sherman_trial::run_slots(s.slots, use_native, dsm, tree, adapter,
            [&](size_t slot, CoroContext* context, auto&& wait) {
                run_slot(adapter, slot, context, wait);
            }, measure, control_timeout);
    };
    if (s.cohort_cap) {
        sherman_trial::LocalCohorts cohorts(lock, s.slots, locks, s.cohort_cap);
        const auto elapsed = run_concurrent(cohorts);
        borrowed = cohorts.borrowed();
        return elapsed;
    }
    return run_concurrent(lock);
}

void writer(const Settings& s) {
    const bool hot = s.workload == "hot";
    DSM& dsm = *DSM::getInstance(DSMConfig(CacheConfig(1), s.writer_count, 1));
    dsm.registerThread();
    if (dsm.getMyNodeID() != s.writer)
        throw std::runtime_error("unexpected Sherman DSM placement");
    const Key keys = s.key_sweep ? sweep_keys : hot ? 1 : 1024;
    std::unique_ptr<Tree> fixture;
    if (s.writer == 0) {
        fixture = std::make_unique<Tree>(&dsm);
        for (Key key = 1; key <= keys; ++key) fixture->insert(key, 1);
    }
    dsm.barrier("sherman-preloaded");
    if (!fixture) fixture = std::make_unique<Tree>(&dsm);
    Tree& tree = *fixture;

    std::map<uint64_t, size_t> leaf_ids;
    std::vector<Key> representatives;
    std::map<uint64_t, lock::LockId> stripes;
    std::vector<Placement> placement(keys + 1);
    uint64_t fingerprint = 14695981039346656037ull;
    for (Key key = 1; key <= keys; ++key) {
        auto leaf = tree.trial_leaf(key, !hot);
        const uint64_t address = leaf.val;
        const auto [entry, fresh] = leaf_ids.emplace(address, representatives.size());
        if (leaf.nodeID != 0) throw std::runtime_error("Sherman data escaped DSM node zero");
        if (fresh) {
            representatives.push_back(key);
        }
        const auto [stripe, new_stripe] = stripes.try_emplace(tree.trial_lock_stripe(leaf), stripes.size());
        if (!s.key_sweep && fresh && !new_stripe)
            throw std::runtime_error("native lock stripes collide");
        // The sweep maps native hash collisions to the same external lock;
        // all three backends therefore serialize the same updates.
        const auto lock = s.key_sweep ? stripe->second : static_cast<lock::LockId>(entry->second);
        placement[key] = {leaf, lock};
        fingerprint = (fingerprint ^ leaf.val) * 1099511628211ull;
        fingerprint = (fingerprint ^ lock) * 1099511628211ull;
    }
    const auto leaves = representatives.size();
    if (s.key_sweep ? (leaves < 2 || stripes.size() > sweep_locks) : leaves != (hot ? 1 : 37))
        throw std::runtime_error("unexpected number of Sherman leaves");

    auto rank_keys = std::move(representatives);
    if (s.key_sweep) {
        rank_keys.resize(keys);
        std::iota(rank_keys.begin(), rank_keys.end(), Key{1});
        if (s.shuffled_ranks) {
            std::mt19937 rng(zipf_permutation_seed);
            std::shuffle(rank_keys.begin(), rank_keys.end(), rng);
        }
    }
    std::vector<Value> expected(keys + 1, 1);
    const auto operations = operation_stream(s, rank_keys, s.writer);
    for (const auto& op : operations)
        if (op.update) ++expected[op.key];
    for (unsigned rank = 0; rank < s.writer_count; ++rank) {
        if (rank == s.writer) continue;
        for (const auto& op : operation_stream(s, rank_keys, rank))
            if (op.update) ++expected[op.key];
    }

    std::vector<int64_t> samples(s.updates);
    ExternalLock lock(s);
    size_t borrowed = 0;
    const auto elapsed = run_operations(s, dsm, tree, lock, operations, placement,
                                        expected, stripes.size(), samples, borrowed);
    lock.stop();
    dsm.barrier("sherman-finished");
    Value final_sum = 0;
    std::vector<Value> leaf_updates(leaves, 0);
    for (Key key = 1; key <= keys; ++key) {
        Value value{};
        if (!tree.search(key, value) || value != expected[key])
            throw std::runtime_error("incorrect final Sherman value for key " + std::to_string(key));
        final_sum += value;
        if (s.key_sweep) leaf_updates[leaf_ids.at(placement[key].leaf.val)] += value - 1;
    }
    std::ofstream output("samples.csv");
    output << (s.key_sweep ? "operation,latency_ns\n" : "update_ns\n");
    for (size_t i = 0; i < samples.size(); ++i) {
        if (s.key_sweep) output << (operations[i].update ? "update," : "search,");
        output << samples[i] << '\n';
    }
    output.close();
    if (!output) throw std::runtime_error("write Sherman latency samples failed");
    std::cout << "SHERMAN_OK " << s.writer << ' ' << s.updates << ' ' << elapsed << ' '
              << leaves << ' ' << fingerprint << ' ' << final_sum << std::endl;
    if (s.cohort_cap) std::cout << "SHERMAN_COHORT " << s.cohort_cap << ' ' << borrowed << std::endl;
    if (s.key_sweep)
        std::cout << "SHERMAN_ZIPF_RANKS " << (s.shuffled_ranks ? "shuffled" : "sequential") << ' '
                  << *std::max_element(leaf_updates.begin(), leaf_updates.end()) << std::endl;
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
