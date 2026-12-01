#include "lock/locks/handoff_layout.h"
#include "lock/locks/handoff_recovery.h"
#include "lock/locks/mu_encoding.h"
#include "lock/locks/lane_layout.h"
#include <csignal>
#include <cstring>
#include <memory>
#include <stdexcept>

namespace {
using namespace lock;
uint64_t* local;
uint64_t* remote;
NodeId fenced = 0;
size_t lane_count = 1;
void require(bool ok) {
    if (!ok) throw std::runtime_error("fixed Handoff takeover regression");
}
}

namespace lock::rdma {
struct Transport::Impl {
    std::vector<uint64_t> words, witness;
    std::vector<Completion> events;
    size_t next;
    explicit Impl(size_t size)
        : words(size / 8), witness(size / 8), next(size - kHandoffScratchReserve) {
        local = words.data();
        remote = witness.data();
    }
};
Transport::Transport(Config cfg) : impl_(std::make_unique<Impl>(cfg.memory_bytes)) {}
Transport::~Transport() = default;
NodeId Transport::self() const { return 2; }
size_t Transport::memory_bytes() const { return impl_->words.size() * 8; }
size_t Transport::remote_memory_bytes(NodeId) const { return memory_bytes(); }
void* Transport::at(size_t offset, size_t length) {
    require(offset + length <= memory_bytes());
    return reinterpret_cast<char*>(local) + offset;
}
void* Transport::allocate(size_t length, size_t) {
    const auto offset = impl_->next;
    impl_->next += length;
    return at(offset, length);
}
void Transport::fence_peer(NodeId peer) {
    fenced = peer;
    auto seal = message(Kind::RecoverySeal, 3);
    seal.position = lane_count;
    impl_->events.push_back({CompletionKind::Receive, 3, 0, 0, seal});
}
void Transport::poll_replication_into(std::vector<Completion>& out, int, size_t) {
    out = std::move(impl_->events);
    impl_->events.clear();
}
void Transport::read_range(NodeId peer, void* dst, size_t bytes, size_t offset, WorkId id) {
    require(peer == 3 && fenced == 1);
    std::memcpy(dst, reinterpret_cast<char*>(remote) + offset, bytes);
    impl_->events.push_back({CompletionKind::Read, peer, id});
}
bool Transport::write(NodeId peer, const void* src, size_t bytes, size_t offset, WorkId id, bool signal) {
    require(peer == 3 && fenced == 1 && signal);
    std::memcpy(reinterpret_cast<char*>(remote) + offset, src, bytes);
    impl_->events.push_back({CompletionKind::Write, peer, id});
    return signal;
}
void Transport::send(NodeId, const Message&, WorkId, bool, size_t) {
    throw std::runtime_error("replacement must not request a client snapshot");
}
} // namespace lock::rdma

int main() {
    rdma::Config cfg;
    cfg.memory_bytes = rdma::kLogOffset + kHandoffScratchReserve + 4096;
    rdma::Transport net(cfg);
    const auto epoch = HandoffDeadline::now() / HandoffDeadline::tick_ns * HandoffDeadline::tick_ns -
                       1'000'000'000;
    const HandoffDeadline clock{100'000, 1'000, 10'000, 0, false, epoch};
    const auto frontier = handoff_frontier_offset(net.memory_bytes()) / 8;
    auto record = [&](uint64_t* memory, uint64_t slot, RequestId id, uint64_t end, LockId key = 0,
                      size_t lanes = 1) {
        const auto offset = handoff_deadline_record_offset(net.memory_bytes(), slot, lanes);
        auto cmd = message(Kind::Acquire, request_node(id), key, id);
        cmd.deadline_ns = end;
        pack_handoff_record(reinterpret_cast<std::byte*>(memory) + offset, cmd, clock);
    };
    auto marker = [&](uint64_t slot) {
        return handoff_marker_offset(net.memory_bytes(), slot, true) / 8;
    };
    const auto a = make_request_id(4, 1), b = make_request_id(5, 1);
    const auto c = make_request_id(6, 1);
    const auto future = epoch + 60'000'000'000;
    record(local, 0, a, future);
    record(remote, 0, a, future);
    local[frontier] = 1;
    record(remote, 1, b, epoch + 1'000); // The repair starts at an unaligned record.
    // A torn record outside the frontier has a command but no valid deadline.
    const auto torn = pack_mu_command(message(Kind::Acquire, request_node(c), 0, c));
    std::memcpy(reinterpret_cast<std::byte*>(remote) + handoff_deadline_record_offset(net.memory_bytes(), 2),
                &torn, sizeof(torn));
    remote[frontier] = 2;
    remote[marker(0)] = a; // Avoid waiting for A's future deadline.
    remote[marker(1)] = c; // Wrong ID provides no cessation evidence for B.
    install_handoff_promotion_trigger();
    std::raise(SIGUSR1);
    require(recover_handoff(net, {1, 2, 3}, clock, 1, 1) == std::vector<uint64_t>{2});
    require(local[frontier] == 2 && local[marker(0)] == a && local[marker(1)] == b);
    require(remote[marker(1)] == b && local[marker(2)] == 0);

    // The witness is ahead on lane zero and the replacement is ahead on lane one.
    lane_count = 2;
    rdma::Transport multi(cfg);
    const auto capacity = handoff_log_capacity(multi.memory_bytes(), true, lane_count);
    const CompactLaneLayout layout(capacity, 1, lane_count);
    const auto lane1 = layout.global_slot(0);
    auto frontier_at = [&](size_t lane) {
        return handoff_frontier_offset(multi.memory_bytes(), lane, lane_count) / 8;
    };
    auto marker_at = [&](uint64_t slot) {
        return handoff_marker_offset(multi.memory_bytes(), slot, true, lane_count) / 8;
    };
    record(remote, 0, a, future, 0, lane_count);
    record(local, lane1, b, future, 1, lane_count);
    remote[frontier_at(0)] = 1;
    local[frontier_at(1)] = 1;
    remote[marker_at(0)] = a;
    local[marker_at(lane1)] = b;
    require(recover_handoff(multi, {1, 2, 3}, clock, 2, 1, 2) ==
            std::vector<uint64_t>({1, 1}));
    require(local[frontier_at(0)] == 1 && remote[frontier_at(1)] == 1);
    require(local[marker_at(0)] == a && remote[marker_at(lane1)] == b);
}
