#include "lock/bench/client.h"
#include "lock/locks/lane_layout.h"
#include <stdexcept>

namespace lock {
void ClientEngine::enqueue_local(size_t slot) {
    auto& op = ops_.at(slot);
    auto& cohort = local_cohorts_.at(op.lock);
    op.phase = Phase::LocalWait;
    if (cohort.tail == kNoSlot) cohort.head = slot;
    else ops_[cohort.tail].next_local = slot;
    cohort.tail = slot;
    ++local_waiting_;
}

size_t ClientEngine::pop_local(LocalCohort& cohort) {
    const auto slot = cohort.head;
    auto& op = ops_.at(slot);
    cohort.head = op.next_local;
    if (cohort.head == kNoSlot) cohort.tail = kNoSlot;
    op.next_local = kNoSlot;
    --local_waiting_;
    return slot;
}

void ClientEngine::try_start_local_owner(size_t slot) {
    auto& cohort = local_cohorts_.at(ops_.at(slot).lock);
    if (cohort.owner != kNoSlot || cohort.head != slot ||
        (!replacement_ && recovery_lanes_ready_ != 0) || net_.peer_failed(leader()))
        return;
    cohort.owner = pop_local(cohort);
    submit_remote(slot);
}

void ClientEngine::clear_local_owner(size_t slot) {
    auto& cohort = local_cohorts_.at(ops_.at(slot).lock);
    if (cohort.owner != slot || cohort.reader != kNoSlot)
        throw std::logic_error("cannot retire a non-owner or a cohort with an active reader");
    cohort.owner = kNoSlot;
    cohort.borrowed = 0;
}

bool ClientEngine::try_borrow(size_t owner_slot, LocalCohort& cohort) {
    auto& owner = ops_.at(owner_slot);
    if (cohort.head == kNoSlot || !ops_[cohort.head].read_only ||
        cohort.borrowed + 1 >= cfg_.handoff_local_cohort_max ||
        owner.skipped || owner.successor || owner.leader_retired ||
        net_.peer_failed(leader()))
        return false;
    // A promoted leader has resolved every old slot, even when our CQE has
    // not been consumed yet. A partial RecoveryReady also seals old cohorts.
    if ((replacement_ && owner.log_slot < recovery_prefix_[lock_lane(owner.lock, cfg_.mu_lanes)]) ||
        (!replacement_ && recovery_lanes_ready_ != 0))
        return false;
    // No fresh lease is issued. The bound covers dispatch and all RDMA
    // effects of this READ, even if the client crashes after posting it.
    if (!cfg_.deadline.can_start(HandoffDeadline::now(), owner.deadline_ns))
        return false;

    owner.phase = Phase::HoldingCohort;
    const size_t reader = pop_local(cohort);
    cohort.reader = reader;
    ++cohort.borrowed;
    ops_[reader].log_slot = owner.log_slot; // Attribute recovery metrics to this lease.
    begin_critical_section(reader);
    return true;
}

size_t ClientEngine::cohort_owner_to_release(size_t slot) {
    auto& cohort = local_cohorts_.at(ops_.at(slot).lock);
    if (cohort.reader == slot) {
        if (ops_.at(cohort.owner).phase != Phase::HoldingCohort)
            throw std::logic_error("borrowed READ without a held cohort");
        cohort.reader = kNoSlot;
        complete(slot);
        slot = cohort.owner;
    }
    if (cohort.owner != slot || cohort.reader != kNoSlot ||
        !ops_[slot].ordered || !ops_[slot].started)
        throw std::logic_error("invalid cohort owner at protected completion");
    // Keep the committed owner until no further borrower can start.
    return try_borrow(slot, cohort) ? kNoSlot : slot;
}
} // namespace lock
