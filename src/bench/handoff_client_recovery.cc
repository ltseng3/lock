#include "lock/bench/client.h"
#include "lock/locks/handoff_layout.h"
#include <algorithm>

namespace lock {
bool ClientEngine::markers_drained() const {
    if (!cfg_.deadline.enabled()) return markers_posted_ == markers_completed_;
    for (const auto& p : replica_markers_)
        if (!p.pending.empty() || p.posted != p.completed) return false;
    return std::all_of(handoffs_pending_.begin(), handoffs_pending_.end(),
                       [](size_t pending) { return pending == 0; });
}

bool ClientEngine::marker_backpressure() const {
    return std::any_of(replica_markers_.begin(), replica_markers_.end(),
                       [&](const auto& p) { return p.pending.size() >= marker_credit_; });
}

void ClientEngine::post_replica_markers() {
    for (size_t i = 0; i < replica_markers_.size(); ++i) {
        auto& p = replica_markers_[i];
        const NodeId peer = cfg_.replicas[i];
        while (!p.pending.empty() && p.posted - p.completed < marker_credit_) {
            const auto [slot, request] = p.pending.front();
            const auto offset = handoff_marker_offset(net_.remote_memory_bytes(peer), slot, true);
            try {
                net_.write_inline(peer, request, offset, kMarkerTokenBase + p.posted + 1);
            } catch (const rdma::PeerUnavailable&) {
                p.disable();
                break;
            }
            ++p.posted;
            p.pending.pop_front();
        }
    }
}

void ClientEngine::send_to_leader(const Message& message, size_t lane) {
    try {
        net_.send(leader(), message, 0, true, lane);
    } catch (const rdma::PeerUnavailable&) {
        if (!cfg_.deadline.enabled()) throw;
        // A submission may have reached the old leader. Wait for the
        // barrier or the original deadline before discarding its local state.
    }
}

void ClientEngine::abandon_waiter(size_t slot) {
    auto& op = ops_.at(slot);
    early_next_.erase(op.request);
    early_start_.erase(op.request);
    early_handoff_.erase(op.request);
    requests_.erase(op.request);
    op.phase = Phase::Idle;
    op.retry_lock = true;
    ++abandoned_;
}

bool ClientEngine::handle_fixed_control(const rdma::Completion& event) {
    const NodeId peer = event.peer;
    const auto node = std::find(cfg_.replicas.begin(), cfg_.replicas.end(), peer);
    if (event.kind == rdma::CompletionKind::PeerFailed) {
        handoffs_pending_.at(peer) = 0;
        if (node != cfg_.replicas.end()) {
            auto& p = replica_markers_.at(static_cast<size_t>(node - cfg_.replicas.begin()));
            p.disable();
            if (cfg_.critical_section_ops && peer == cfg_.replicas.back())
                throw std::runtime_error("protected data replica unavailable");
        }
        return true;
    }
    if (event.kind == rdma::CompletionKind::Send && event.work_id == kHandoffSend) {
        auto& count = handoffs_pending_.at(peer);
        if (!count) throw std::runtime_error("unexpected HANDOFF completion");
        --count;
        return true;
    }
    if (event.kind == rdma::CompletionKind::Write && event.work_id > kMarkerTokenBase &&
        node != cfg_.replicas.end()) {
        auto& p = replica_markers_.at(static_cast<size_t>(node - cfg_.replicas.begin()));
        if (p.unavailable) return true;
        if (p.completed == p.posted || event.work_id != kMarkerTokenBase + p.completed + 1)
            throw std::runtime_error("out-of-order replica marker completion");
        ++p.completed;
        return true;
    }
    if (event.kind != rdma::CompletionKind::Receive) return false;
    if (event.message.sender != peer) throw std::runtime_error("message sender mismatch");
    if (message_kind(event.message) == Kind::RecoveryReady) {
        if (peer != cfg_.replicas[1] || event.lane)
            throw std::runtime_error("invalid recovery ready sender");
        if (replacement_) return true;
        replacement_ = peer;
        recovery_prefix_ = event.message.position;
        // Takeover has fenced the original leader. Its inline marker WRs
        // no longer consume client credits, even if their CQEs never arrive.
        replica_markers_.front().disable();
        stop_sent_ = 0;
        server_stopped_ = false;
        // The replacement has resolved every possible old acquisition.
        // Only locally unstarted operations may be retried.
        for (size_t i = 0; i < ops_.size(); ++i)
            if (ops_[i].phase == Phase::WaitOrder && !ops_[i].started)
                abandon_waiter(i);
        retired_.clear();
        return true;
    }
    return replacement_ && peer == cfg_.replicas.front();
}

} // namespace lock
