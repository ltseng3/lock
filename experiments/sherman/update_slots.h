#pragma once

#include "Common.h"

#include <chrono>
#include <exception>
#include <stdexcept>
#include <vector>

namespace sherman_trial {

enum class LockWait { None, Acquire, Release, Done };

// One progress loop per writer. A slot is resumed by a DSM completion, a
// native local-lock retry, or a change in its external lock's state.
template<class Dsm, class Tree, class Lock, class RunSlot, class Measure>
auto run_slots(size_t slots, bool use_native, Dsm& dsm, Tree& tree, Lock& lock,
               RunSlot&& run_slot, Measure&& measure, std::chrono::seconds timeout) {
    std::exception_ptr failure;
    std::vector<LockWait> waiting(slots, LockWait::None);
    size_t active = slots;
    CoroCall master;
    std::vector<CoroCall> workers;
    workers.reserve(slots);
    for (size_t slot = 0; slot < slots; ++slot) {
        workers.emplace_back([&, slot](CoroYield& yield) {
            try {
                CoroContext context{&yield, &master, static_cast<int>(slot)};
                run_slot(slot, &context, [&](LockWait phase) {
                    waiting[slot] = phase;
                    yield(master);
                });
                --active;
            } catch (const std::exception&) {
                failure = std::current_exception();
            }
            // Returning from a symmetric coroutine would return to the
            // thread that called master and leave the other slots suspended.
            waiting[slot] = LockWait::Done;
            yield(master);
        });
    }
    master = CoroCall([&](CoroYield& yield) {
        try {
            auto resume = [&](size_t slot) {
                if (slot >= workers.size() || waiting[slot] == LockWait::Done || !workers[slot])
                    throw std::runtime_error("invalid Sherman completion slot");
                waiting[slot] = LockWait::None;
                yield(workers[slot]);
            };
            for (size_t slot = 0; slot < slots && !failure; ++slot) resume(slot);
            auto last_progress = std::chrono::steady_clock::now();
            while (active && !failure) {
                bool progressed = false;
                uint64_t slot;
                for (size_t i = 0; i < 32 && !failure && dsm.poll_rdma_cq_once(slot); ++i) {
                    resume(slot);
                    progressed = true;
                }
                if (failure) break;
                if (use_native) {
                    if (!failure && tree.trial_local_waiter(slot)) {
                        const auto before = active;
                        resume(slot);
                        progressed = progressed || active < before;
                    }
                } else {
                    lock.poll();
                    for (size_t i = 0; i < slots && !failure; ++i) {
                        if ((waiting[i] == LockWait::Acquire && lock.owns(i)) ||
                            (waiting[i] == LockWait::Release && lock.idle(i))) {
                            resume(i);
                            progressed = true;
                        }
                    }
                }
                if (progressed) last_progress = std::chrono::steady_clock::now();
                else if (std::chrono::steady_clock::now() - last_progress > timeout)
                    throw std::runtime_error("Sherman update progress timed out");
            }
        } catch (const std::exception&) {
            failure = std::current_exception();
        }
    });
    const auto elapsed = measure([&] { master(); });
    if (failure) std::rethrow_exception(failure);
    return elapsed;
}

} // namespace sherman_trial
