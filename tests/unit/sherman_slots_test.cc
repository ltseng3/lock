#include "local_cohorts.h"
#include "update_slots.h"

#include <array>
#include <deque>
#include <stdexcept>

namespace {

struct Completions {
    std::deque<uint64_t> pending;

    bool poll_rdma_cq_once(uint64_t& slot) {
        if (pending.empty()) return false;
        slot = pending.front();
        pending.pop_front();
        return true;
    }
    bool trial_local_waiter(uint64_t& slot) { return poll_rdma_cq_once(slot); }
};

struct ExternalLock {
    enum Phase { Idle, Requested, Held, Released };
    std::array<Phase, define::kMaxCoro> phases{};
    bool owns(size_t slot) const { return phases.at(slot) == Held; }
    bool idle(size_t slot) const { return phases.at(slot) == Idle; }
    size_t grants = 0;
    bool allow_borrow = true;
    void submit(size_t slot, size_t) {
        if (!idle(slot)) throw std::logic_error("duplicate remote submission");
        phases[slot] = Requested;
        ++grants;
    }
    void enter(size_t slot) const {
        if (!owns(slot)) throw std::logic_error("invalid remote owner");
    }
    bool can_borrow(size_t slot) const {
        enter(slot);
        return allow_borrow;
    }
    void finish(size_t slot) {
        enter(slot);
        phases[slot] = Released;
    }
    void poll() {
        for (auto& phase : phases) {
            if (phase == Requested) phase = Held;
            else if (phase == Released) phase = Idle;
        }
    }
};

void check(bool condition) {
    if (!condition) throw std::runtime_error("Sherman coroutine scheduling regression");
}

void test_cohort(size_t cap, bool allow_borrow) {
    constexpr size_t updates = 20;
    ExternalLock remote;
    remote.allow_borrow = allow_borrow;
    sherman_trial::LocalCohorts local(remote, updates + 1, 2, cap);
    for (size_t slot = 0; slot < updates; ++slot) local.submit(slot, 0);
    local.submit(updates, 1);
    local.poll();
    check(remote.grants == 2 && local.owns(updates));
    local.enter(updates);
    local.finish(updates);
    for (size_t slot = 0; slot < updates; ++slot) {
        check(local.owns(slot));
        for (size_t waiter = slot + 1; waiter < updates; ++waiter) check(!local.owns(waiter));
        local.enter(slot);
        local.finish(slot);
        local.poll();
        local.poll();
        check(local.idle(slot));
    }
    const auto limit = allow_borrow ? cap : 1;
    const auto grants = (updates + limit - 1) / limit;
    check(remote.grants == grants + 1 && local.borrowed() == updates - grants);
    check(local.idle(updates));
}

void test_cohort_token_reuse() {
    ExternalLock remote;
    sherman_trial::LocalCohorts local(remote, 2, 2, 4);
    local.submit(0, 0);
    local.submit(1, 0);
    local.poll();
    local.enter(0);
    local.finish(0);
    check(local.idle(0) && local.owns(1));
    local.submit(0, 1);
    local.poll();
    check(local.owns(0) && local.owns(1) && remote.grants == 2);
    for (size_t slot : {0, 1}) {
        local.enter(slot);
        local.finish(slot);
    }
    local.poll();
    check(local.idle(0) && local.idle(1));
}

void test_cohorted_scheduler() {
    using sherman_trial::LockWait;
    using namespace std::chrono_literals;
    constexpr size_t slots = 32;
    constexpr size_t leaves = 4;
    Completions dsm, local_waiters;
    ExternalLock remote;
    sherman_trial::LocalCohorts local(remote, slots, leaves, 4);
    std::array<bool, leaves> updating{};
    auto worker = [&](size_t slot, CoroContext* context, auto&& wait) {
        const auto leaf = slot % leaves;
        for (size_t update = 0; update < 3; ++update) {
            local.submit(slot, leaf);
            wait(LockWait::Acquire);
            local.enter(slot);
            check(!updating[leaf]);
            updating[leaf] = true;
            dsm.pending.push_back(slot);
            (*context->yield)(*context->master);
            updating[leaf] = false;
            local.finish(slot);
            wait(LockWait::Release);
            check(local.idle(slot));
        }
    };
    sherman_trial::run_slots(slots, false, dsm, local_waiters, local,
                             worker, [](auto&& run) { run(); return 0; }, 5s);
    check(local.borrowed() > 0 && local.borrowed() + remote.grants == 3 * slots);
}

} // namespace

int main() {
    using sherman_trial::LockWait;
    using namespace std::chrono_literals;
    for (size_t cap : {1, 4, 16}) test_cohort(cap, true);
    test_cohort(16, false);
    test_cohort_token_reuse();
    test_cohorted_scheduler();
    for (bool native : {true, false}) {
        Completions dsm, local;
        ExternalLock lock;
        std::array<unsigned, define::kMaxCoro> completed{};
        size_t started = 0;
        auto worker = [&](size_t slot, CoroContext* ctx, auto&& wait) {
            ++started;
            for (int update = 0; update < 3; ++update) {
                if (native) {
                    local.pending.push_back(slot);
                    (*ctx->yield)(*ctx->master);
                } else {
                    check(lock.idle(slot));
                    lock.phases[slot] = ExternalLock::Requested;
                    wait(LockWait::Acquire);
                    check(lock.owns(slot));
                }
                dsm.pending.push_back(slot);
                (*ctx->yield)(*ctx->master);
                check(started == completed.size());
                if (!native) {
                    lock.phases[slot] = ExternalLock::Released;
                    wait(LockWait::Release);
                    check(lock.idle(slot));
                }
                ++completed[slot];
            }
        };
        sherman_trial::run_slots(completed.size(), native, dsm, local, lock,
                                 worker, [](auto&& run) { run(); return 0; }, 5s);
        for (auto count : completed) check(count == 3);
        check(dsm.pending.empty() && local.pending.empty());
    }
}
