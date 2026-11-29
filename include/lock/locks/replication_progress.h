#pragma once
#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include "lock/rdma/completion_prefix.h"
#include <functional>
#include <stdexcept>
#include <vector>

namespace lock {
// Failure-free RC replication progress for ONE lane. A prefix is exclusive:
// prefix=N means all local slots [0,N) have completed on that follower.
// Every posted batch is signaled; a CQE identifies the end of that batch.
// No state here is durable election/recovery metadata.
class ReplicationProgress {
public:
    static constexpr size_t max_outstanding_batches = 512;
    explicit ReplicationProgress(size_t followers, uint64_t begin = 0,
                                 size_t batch_limit = max_outstanding_batches)
        : followers_(followers), batch_limit_(batch_limit), posted_(begin), committed_(begin) {
        if (!batch_limit || batch_limit > max_outstanding_batches)
            throw std::invalid_argument("invalid replication batch credit");
        if (followers != 2 && followers != 4)
            throw std::invalid_argument("replication requires 2 or 4 followers");
        for (auto& f : followers_) f.resume(begin);
    }
    bool can_post() const {
        for (size_t i = 0; i < followers_.size(); ++i)
            if (!failed_[i] && followers_[i].pending() >= batch_limit_) return false;
        return true;
    }
    // Call after a batch is successfully posted to every follower.
    // Partial posting is fatal; callers must not retry or publish a commit.
    void posted(uint64_t end) {
        if (end <= posted_ || !can_post())
            throw std::runtime_error("invalid replication batch end or credit");
        for (size_t i = 0; i < followers_.size(); ++i)
            if (!failed_[i]) followers_[i].post(end);
        posted_ = end;
    }
    void completed(size_t follower, uint64_t end) {
        if (failed_.at(follower)) return;
        followers_.at(follower).complete(end);
        std::array<uint64_t, 4> prefixes{};
        for (size_t i = 0; i < followers_.size(); ++i)
            prefixes[i] = followers_[i].completed();
        // Leader contributes one copy. The quorum-th highest follower
        // prefix is the largest contiguous prefix present on a majority.
        std::sort(prefixes.begin(), prefixes.end(),
                  std::greater<uint64_t>{});
        committed_ = std::max(committed_, prefixes[followers_.size() / 2 - 1]);
    }
    void fail(size_t follower) {
        failed_.at(follower) = true;
        if (static_cast<size_t>(std::count(failed_.begin(), failed_.end(), true)) >
            followers_.size() / 2)
            throw std::runtime_error("replication lost its quorum");
    }
    uint64_t committed() const { return committed_; }
    uint64_t posted() const { return posted_; }
private:
    std::array<bool, 4> failed_{};
    std::vector<rdma::CompletionPrefix<max_outstanding_batches>> followers_;
    size_t batch_limit_;
    uint64_t posted_ = 0, committed_ = 0;
};
} // namespace lock
