#pragma once

#include <cstddef>
#include <deque>
#include <stdexcept>
#include <vector>

namespace sherman_trial {

inline constexpr size_t max_cohort_cap = 16;

// Only the progress loop touches this queue. Each leaf holds at most one
// remote token and has at most one local writer executing protected work.
// A token can outlive its first writer's coroutine slot.
template<class RemoteLock>
class LocalCohorts {
public:
    LocalCohorts(RemoteLock& remote, size_t slots, size_t locks, size_t cap)
        : remote_(remote), cap_(cap), operations_(slots), cohorts_(locks) {
        if (!slots || !locks || !cap || cap > max_cohort_cap)
            throw std::invalid_argument("invalid Sherman cohort settings");
        tokens_.reserve(slots);
        for (size_t token = slots; token > 0; --token) tokens_.push_back(token - 1);
    }

    bool owns(size_t slot) const { return operations_.at(slot).phase == Phase::Owned; }
    bool idle(size_t slot) const { return operations_.at(slot).phase == Phase::Idle; }
    size_t borrowed() const { return borrowed_; }

    void submit(size_t slot, size_t lock) {
        auto& op = operations_.at(slot);
        auto& cohort = cohorts_.at(lock);
        if (!idle(slot)) throw std::logic_error("cohort slot already active");
        op = {Phase::Queued, lock};
        cohort.waiting.push_back(slot);
        try_start(lock, cohort);
    }

    void enter(size_t slot) {
        remote_.enter(owned_cohort(slot).token);
    }

    void finish(size_t slot) {
        auto& cohort = owned_cohort(slot);
        auto& op = operations_.at(slot);
        if (cohort.served < cap_ && !cohort.waiting.empty() && remote_.can_borrow(cohort.token)) {
            op.phase = Phase::Idle;
            take_waiter(cohort, Phase::Owned);
            ++cohort.served;
            ++borrowed_;
        } else {
            remote_.finish(cohort.token);
            op.phase = Phase::Releasing;
        }
    }

    void poll() {
        remote_.poll();
        for (size_t lock = 0; lock < cohorts_.size(); ++lock) {
            auto& cohort = cohorts_[lock];
            if (cohort.token != none) {
                auto& owner = operations_[cohort.owner];
                if (owner.phase == Phase::Acquiring && remote_.owns(cohort.token)) {
                    owner.phase = Phase::Owned;
                } else if (owner.phase == Phase::Releasing && remote_.idle(cohort.token)) {
                    owner.phase = Phase::Idle;
                    tokens_.push_back(cohort.token);
                    cohort.token = cohort.owner = none;
                }
            }
            try_start(lock, cohort);
        }
    }

private:
    static constexpr size_t none = static_cast<size_t>(-1);
    enum class Phase { Idle, Queued, Acquiring, Owned, Releasing };
    struct Operation {
        Phase phase = Phase::Idle;
        size_t lock = 0;
    };
    struct Cohort {
        size_t token = none;
        size_t owner = none;
        size_t served = 0;
        std::deque<size_t> waiting;
    };

    Cohort& owned_cohort(size_t slot) {
        if (!owns(slot)) throw std::logic_error("cohort work requires ownership");
        auto& cohort = cohorts_[operations_[slot].lock];
        if (cohort.owner != slot) throw std::logic_error("cohort owner mismatch");
        return cohort;
    }

    void take_waiter(Cohort& cohort, Phase phase) {
        cohort.owner = cohort.waiting.front();
        cohort.waiting.pop_front();
        operations_[cohort.owner].phase = phase;
    }

    void try_start(size_t lock, Cohort& cohort) {
        if (cohort.token != none || cohort.waiting.empty() || tokens_.empty() ||
            !remote_.idle(tokens_.back()))
            return;
        cohort.token = tokens_.back();
        tokens_.pop_back();
        remote_.submit(cohort.token, lock);
        cohort.served = 1;
        take_waiter(cohort, Phase::Acquiring);
    }

    RemoteLock& remote_;
    size_t cap_;
    size_t borrowed_ = 0;
    std::vector<Operation> operations_;
    std::vector<Cohort> cohorts_;
    std::vector<size_t> tokens_;
};

} // namespace sherman_trial
