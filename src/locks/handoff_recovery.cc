#include "lock/locks/handoff_recovery.h"
#include "lock/locks/handoff_layout.h"
#include "lock/locks/mu_encoding.h"

#include <algorithm>
#include <atomic>
#include <csignal>
#include <iostream>
#include <thread>

namespace lock {
namespace {
using Clock = std::chrono::steady_clock;
volatile std::sig_atomic_t promoting = 0;
void request_promotion(int) { promoting = 1; }

uint64_t load(uint64_t& word) {
    return std::atomic_ref<uint64_t>(word).load(std::memory_order_acquire);
}

void store(uint64_t& word, uint64_t value) {
    std::atomic_ref<uint64_t>(word).store(value, std::memory_order_release);
}

uint64_t elapsed_ns(Clock::time_point start) {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - start).count();
}

class TakeoverLink {
public:
    TakeoverLink(rdma::Transport& net, NodeId peer, Clock::time_point limit)
        : net_(net), peer_(peer), limit_(limit) { events_.reserve(64); }

    void check_watchdog() const {
        if (Clock::now() >= limit_) throw std::runtime_error("Handoff recovery watchdog");
    }
    rdma::Completion wait(rdma::CompletionKind kind, WorkId id) {
        while (true) {
            check_watchdog();
            net_.poll_replication_into(events_);
            if (events_.empty()) continue;
            const auto& event = events_.front();
            if (events_.size() != 1 || event.peer != peer_ || event.kind != kind ||
                (kind != rdma::CompletionKind::Receive && event.work_id != id))
                throw std::runtime_error("unexpected Handoff takeover completion");
            return event;
        }
    }
    void read(void* dst, size_t bytes, size_t offset) {
        net_.read_range(peer_, dst, bytes, offset, next_);
        wait(rdma::CompletionKind::Read, next_++);
    }
    void write(const void* src, size_t bytes, size_t offset) {
        net_.write(peer_, src, bytes, offset, next_);
        wait(rdma::CompletionKind::Write, next_++);
    }
private:
    rdma::Transport& net_;
    NodeId peer_;
    Clock::time_point limit_;
    std::vector<rdma::Completion> events_;
    WorkId next_ = 2;
};
} // namespace

void install_handoff_promotion_trigger() {
    if (std::signal(SIGUSR1, request_promotion) == SIG_ERR)
        throw std::runtime_error("cannot install Handoff promotion trigger");
}

uint64_t recover_handoff(rdma::Transport& net, const std::vector<NodeId>& replicas,
                         const HandoffDeadline& deadline, size_t locks,
                         uint64_t watchdog_seconds) {
    while (!promoting) std::this_thread::sleep_for(std::chrono::microseconds(100));
    const auto start = Clock::now();
    const auto limit = start + std::chrono::seconds(watchdog_seconds);
    const NodeId replacement = replicas.at(1), witness = replicas.at(2);
    net.fence_peer(replicas.front());
    const size_t bytes = net.memory_bytes();
    const size_t capacity = handoff_log_capacity(bytes, true);
    const size_t frontier_offset = handoff_frontier_offset(bytes);
    if (net.remote_memory_bytes(net.self() == replacement ? witness : replacement) != bytes)
        throw std::runtime_error("Handoff recovery requires identical replica memory layouts");
    auto& frontier = *static_cast<uint64_t*>(net.at(frontier_offset, sizeof(uint64_t)));
    const uint64_t local = load(frontier);
    if (local > capacity) throw std::runtime_error("invalid local publication frontier");

    if (net.self() == witness) {
        TakeoverLink link(net, replacement, limit);
        auto seal = message(Kind::RecoverySeal, witness);
        seal.position = local;
        net.send(replacement, seal, 1);
        link.wait(rdma::CompletionKind::Send, 1);
        while (true) std::this_thread::sleep_for(std::chrono::hours(24));
    }
    if (net.self() != replacement) throw std::logic_error("invalid Handoff replacement identity");
    TakeoverLink link(net, witness, limit);
    const auto seal = link.wait(rdma::CompletionKind::Receive, 0).message;
    if (seal.sender != witness || message_kind(seal) != Kind::RecoverySeal || seal.position > capacity)
        throw std::runtime_error("invalid publication frontier from survivor");
    const auto remote = seal.position;
    // A single fenced writer populated both prefixes without overwriting a
    // published slot. Every old quorum intersects these two survivors.
    const auto recovered = std::max(local, remote);
    constexpr size_t chunk = 64 * 1024;
    for (uint64_t begin = std::min(local, remote); begin < recovered;) {
        const size_t count = std::min<uint64_t>(chunk, recovered - begin);
        const size_t offset = handoff_deadline_record_offset(bytes, begin);
        const size_t length = count * 2 * sizeof(uint64_t);
        auto* data = net.at(offset, length);
        if (local < remote) link.read(data, length, offset);
        else link.write(data, length, offset);
        begin += count;
    }
    store(frontier, recovered);
    if (remote < local) link.write(&frontier, sizeof(frontier), frontier_offset);
    const auto prefix_ns = elapsed_ns(start);

    struct Pending { uint64_t slot, request, deadline; };
    std::vector<Pending> unresolved;
    auto* remote_markers = static_cast<uint64_t*>(net.allocate(chunk * sizeof(uint64_t)));
    auto* records = static_cast<uint64_t*>(net.at(rdma::kLogOffset, capacity * 16));
    const size_t marker_base = handoff_marker_offset(bytes, 0, true);
    auto* markers = static_cast<uint64_t*>(net.at(marker_base, capacity * sizeof(uint64_t)));
    uint64_t expired = 0;
    for (uint64_t begin = 0; begin < recovered;) {
        const size_t count = std::min<uint64_t>(chunk, recovered - begin);
        link.read(remote_markers, count * sizeof(uint64_t), marker_base + begin * sizeof(uint64_t));
        const uint64_t now = HandoffDeadline::now();
        for (size_t n = 0; n < count; ++n) {
            const auto i = begin + n;
            const auto cmd = unpack_mu_command(records[2 * i]);
            const auto end = records[2 * i + 1];
            if (!end || message_kind(cmd) != Kind::Acquire || cmd.lock_id >= locks)
                throw std::runtime_error("invalid recovered Handoff acquisition");
            if (load(markers[i]) == cmd.request || remote_markers[n] == cmd.request) {
                store(markers[i], cmd.request);
            } else if (deadline.expired(now, end)) {
                store(markers[i], cmd.request);
                ++expired;
            } else {
                unresolved.push_back({i, cmd.request, end});
            }
        }
        begin += count;
    }
    const auto marker_merge_ns = elapsed_ns(start) - prefix_ns;
    while (!unresolved.empty()) {
        link.check_watchdog();
        const uint64_t now = HandoffDeadline::now();
        std::erase_if(unresolved, [&](const Pending& p) {
            if (load(markers[p.slot]) == p.request) return true;
            if (!deadline.expired(now, p.deadline)) return false;
            store(markers[p.slot], p.request);
            ++expired;
            return true;
        });
        if (!unresolved.empty()) std::this_thread::sleep_for(std::chrono::microseconds(25));
    }
    const auto barrier_ns = elapsed_ns(start) - prefix_ns;
    for (uint64_t begin = 0; begin < recovered;) {
        const size_t count = std::min<uint64_t>(chunk, recovered - begin);
        link.write(markers + begin, count * sizeof(uint64_t), marker_base + begin * sizeof(uint64_t));
        begin += count;
    }
    const auto total_ns = elapsed_ns(start);
    std::cout << "HANDOFF_RECOVERY_RESULT {\"recovered\":" << recovered
              << ",\"expired\":" << expired << ",\"prefix_ns\":" << prefix_ns
              << ",\"barrier_ns\":" << barrier_ns
              << ",\"marker_merge_ns\":" << marker_merge_ns
              << ",\"quiesce_wait_ns\":" << barrier_ns - marker_merge_ns
              << ",\"marker_copy_ns\":" << total_ns - prefix_ns - barrier_ns
              << ",\"total_ns\":" << total_ns
              << "}" << std::endl;
    return recovered;
}
} // namespace lock
