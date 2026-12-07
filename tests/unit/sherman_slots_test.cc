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

} // namespace

int main() {
    using sherman_trial::LockWait;
    using namespace std::chrono_literals;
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
