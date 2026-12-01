#pragma once

#include "lock/rdma/transport.h"

#include <bit>
#include <chrono>
#include <span>
#include <stdexcept>
#include <vector>

namespace lock::exclusive {

enum class Protocol { DecLock = 1, ShiftLock = 2 };

using Clock = std::chrono::steady_clock;
constexpr unsigned kWorkerBits = 8;
constexpr size_t kMaxWorkers = size_t{1} << kWorkerBits;

// CQL uses a single FAA word: a 40-bit queue head and a 24-bit occupancy.
// Each 8-byte ring slot holds a 40-bit ticket and a 24-bit client route.
constexpr unsigned kRouteBits = 24;
constexpr uint64_t kRouteMask = (uint64_t{1} << kRouteBits) - 1;
constexpr uint64_t kTicketLimit = uint64_t{1} << (64 - kRouteBits);
constexpr uint64_t kWorkerMask = kMaxWorkers - 1;

struct Layout {
    Protocol protocol;
    size_t ring;

    Layout(Protocol selected, size_t max_pending)
        : protocol(selected), ring(0) {
        if (!max_pending || max_pending > 254 * kMaxWorkers)
            throw std::invalid_argument("invalid number of benchmark workers");
        if (protocol == Protocol::DecLock) ring = std::bit_ceil(max_pending);
    }

    size_t bytes_per_lock() const { return (1 + ring) * sizeof(uint64_t); }
    size_t header(LockId id) const { return rdma::kLogOffset + id * bytes_per_lock(); }
    size_t index(uint64_t ticket) const { return ticket & (ring - 1); }
    size_t entry(LockId id, uint64_t ticket) const {
        return header(id) + (1 + index(ticket)) * sizeof(uint64_t);
    }
};

struct Counters {
    uint64_t faa = 0, cas = 0, reads = 0, writes = 0;
    uint64_t enqueue_retries = 0, clear_misses = 0, refetches = 0;
    uint64_t peer_sends = 0, local_notifications = 0;
};

struct Finished {
    size_t worker;
    Clock::time_point submitted, acquired, released;
};

template<Protocol protocol, class Network = rdma::Transport>
class Client {
public:
    Client(Network& net, NodeId memory, size_t workers, Layout layout)
        : net_(net), self_(net.self()), memory_(memory), layout_(layout), workers_(workers) {
        if (!workers || workers > kMaxWorkers || layout.protocol != protocol)
            throw std::invalid_argument("invalid exclusive benchmark client layout");
        scratch_ = static_cast<uint64_t*>(
            net_.allocate(workers * layout_.bytes_per_lock(), 64));
        finished_.reserve(workers);
        local_messages_.reserve(2 * workers);
    }

    void submit(size_t slot, LockId lock, Clock::time_point now) {
        auto& w = workers_[slot];
        if (w.phase != Phase::Idle) throw std::logic_error("worker already has a request");
        w.lock = lock;
        w.offset = layout_.header(lock);
        w.submitted = now;
        ++active_;

        if constexpr (protocol == Protocol::DecLock) {
            w.phase = Phase::CqlEnqueue;
            w.grant_seen = false;
            ++counters_.faa;
            net_.fetch_add(memory_, result(slot), w.offset, 1, work_id(slot));
        } else {
            w.request = make_request_id(self_, (++w.generation << kWorkerBits) | slot);
            w.successor = 0;
            w.expected = 0;
            w.phase = Phase::ShiftEnqueue;
            ++counters_.cas;
            net_.compare_swap(memory_, result(slot), w.offset, 0, w.request, work_id(slot));
        }
    }

    void handle(const rdma::Completion& event) {
        using rdma::CompletionKind;
        if (event.kind == CompletionKind::Send) return;
        if (event.kind == CompletionKind::Receive) {
            receive(event.peer, event.message);
            return;
        }
        if (event.peer != memory_ || !event.work_id || event.work_id > workers_.size())
            throw std::runtime_error("unexpected lock work completion");

        const size_t slot = static_cast<size_t>(event.work_id - 1);
        if constexpr (protocol == Protocol::DecLock)
            cql_completion(slot, event.kind);
        else
            shift_completion(slot, event.kind);
    }

    // Process local notifications after the CQ batch. This avoids reentrant
    // handoff chains and uses the same handlers as the remote path.
    void drain_local() {
        for (size_t i = 0; i < local_messages_.size(); ++i) {
            const Message m = local_messages_[i];
            receive(self_, m);
        }
        local_messages_.clear();
    }

    std::span<const Finished> finished() const { return finished_; }
    void clear_finished() { finished_.clear(); }
    size_t active() const { return active_; }
    const Counters& counters() const { return counters_; }

private:
    enum class Phase {
        Idle, CqlEnqueue, CqlPublish, CqlWaitGrant, CqlDequeue, CqlRefetch,
        ShiftEnqueue, ShiftWaitGrant, ShiftClear, ShiftWaitSuccessor
    };
    struct Worker {
        Phase phase = Phase::Idle;
        LockId lock = 0;
        size_t offset = 0;
        Clock::time_point submitted{}, acquired{};
        uint64_t ticket = 0;
        uint64_t next_ticket = 0;
        bool grant_seen = false;
        uint64_t generation = 0;
        uint64_t expected = 0;
        RequestId request = 0, successor = 0;
    };

    static WorkId work_id(size_t slot) { return slot + 1; }
    uint64_t* result(size_t slot) { return scratch_ + slot * (1 + layout_.ring); }

    void finish(size_t slot) {
        auto& w = workers_[slot];
        finished_.push_back({slot, w.submitted, w.acquired, Clock::now()});
        w.phase = Phase::Idle;
        --active_;
    }

    void send_to(NodeId dest, const Message& m) {
        if (dest == self_) {
            local_messages_.push_back(m);
            ++counters_.local_notifications;
        } else {
            net_.send(dest, m, 0, false);
            ++counters_.peer_sends;
        }
    }

    void release(size_t slot) {
        auto& w = workers_[slot];
        w.acquired = Clock::now();

        if constexpr (protocol == Protocol::DecLock) {
            w.phase = Phase::CqlDequeue;
            ++counters_.faa;
            ++counters_.reads;
            // Adding 2^24-1 decrements nonzero occupancy and advances the head.
            net_.fetch_add_read(memory_, result(slot), w.offset, kRouteMask,
                                {result(slot) + 1, layout_.ring},
                                w.offset + sizeof(uint64_t), work_id(slot));
        } else if (w.successor) {
            shift_grant(slot);
        } else {
            w.phase = Phase::ShiftClear;
            ++counters_.cas;
            net_.compare_swap(memory_, result(slot), w.offset, w.request, 0, work_id(slot));
        }
    }

    void cql_completion(size_t slot, rdma::CompletionKind kind) {
        using rdma::CompletionKind;
        auto& w = workers_[slot];
        switch (w.phase) {
        case Phase::CqlEnqueue: {
            if (kind != CompletionKind::FetchAdd) break;
            const uint64_t old = *result(slot);
            const uint64_t pending = old & kRouteMask;
            const uint64_t head = old >> kRouteBits;
            if (pending >= layout_.ring || head + pending >= kTicketLimit - 1)
                throw std::runtime_error("CQL ring or ticket overflow");
            if (!pending) {
                release(slot);
                return;
            }
            w.ticket = head + pending;
            w.phase = Phase::CqlPublish;
            ++counters_.writes;
            const uint64_t entry = (w.ticket << kRouteBits) |
                                   (static_cast<uint64_t>(self_) << kWorkerBits) | slot;
            net_.write_inline(memory_, entry, layout_.entry(w.lock, w.ticket),
                              work_id(slot));
            return;
        }
        case Phase::CqlPublish:
            if (kind != CompletionKind::Write) break;
            if (w.grant_seen) release(slot);
            else w.phase = Phase::CqlWaitGrant;
            return;
        case Phase::CqlDequeue: {
            if (kind != CompletionKind::Read) break;
            const uint64_t old = *result(slot);
            const uint64_t pending = old & kRouteMask;
            if (!pending) throw std::runtime_error("dequeued an empty CQL ring");
            if (pending == 1) finish(slot);
            else {
                w.next_ticket = (old >> kRouteBits) + 1;
                cql_grant_or_refetch(slot, result(slot)[1 + layout_.index(w.next_ticket)]);
            }
            return;
        }
        case Phase::CqlRefetch:
            if (kind != CompletionKind::Read) break;
            cql_grant_or_refetch(slot, *result(slot));
            return;
        default:
            break;
        }
        throw std::runtime_error("unexpected CQL completion");
    }

    void cql_grant_or_refetch(size_t slot, uint64_t entry) {
        auto& w = workers_[slot];
        const NodeId dest = static_cast<NodeId>((entry & kRouteMask) >> kWorkerBits);
        if ((entry >> kRouteBits) == w.next_ticket && dest) {
            Message grant = message(Kind::Handoff, self_, w.lock,
                                    work_id(entry & kWorkerMask));
            grant.position = w.next_ticket;
            send_to(dest, grant);
            finish(slot);
        } else {
            w.phase = Phase::CqlRefetch;
            ++counters_.reads;
            ++counters_.refetches;
            net_.read_word(memory_, result(slot), layout_.entry(w.lock, w.next_ticket),
                           work_id(slot));
        }
    }

    void shift_completion(size_t slot, rdma::CompletionKind kind) {
        auto& w = workers_[slot];
        if (kind != rdma::CompletionKind::CompareSwap)
            throw std::runtime_error("unexpected ShiftLock completion");
        const uint64_t old = *result(slot);
        if (w.phase == Phase::ShiftEnqueue) {
            if (old != w.expected) {
                w.expected = old;
                ++counters_.enqueue_retries;
                ++counters_.cas;
                net_.compare_swap(memory_, result(slot), w.offset, old, w.request, work_id(slot));
            } else if (!old) {
                release(slot);
            } else {
                w.phase = Phase::ShiftWaitGrant;
                Message next = message(Kind::Next, self_, w.lock, old);
                next.other = w.request;
                send_to(request_node(old), next);
            }
        } else if (w.phase == Phase::ShiftClear) {
            if (old == w.request) {
                if (w.successor) throw std::runtime_error("cleared a tail with a successor");
                finish(slot);
            } else {
                ++counters_.clear_misses;
                if (w.successor) shift_grant(slot);
                else w.phase = Phase::ShiftWaitSuccessor;
            }
        } else {
            throw std::runtime_error("unexpected ShiftLock CAS completion");
        }
    }

    void shift_grant(size_t slot) {
        const auto& w = workers_[slot];
        Message grant = message(Kind::Handoff, self_, w.lock, w.successor);
        grant.other = w.request;
        send_to(request_node(w.successor), grant);
        finish(slot);
    }

    void receive(NodeId peer, const Message& msg) {
        if (msg.sender != peer || !msg.request)
            throw std::runtime_error("invalid lock notification sender or request");
        const Kind kind = message_kind(msg);
        if constexpr (protocol == Protocol::DecLock) {
            if (kind != Kind::Handoff || msg.request > workers_.size())
                throw std::runtime_error("invalid CQL grant");
            const size_t slot = static_cast<size_t>(msg.request - 1);
            auto& w = workers_[slot];
            if (w.lock != msg.lock_id || w.ticket != msg.position || w.grant_seen)
                throw std::runtime_error("CQL grant does not name the current request");
            if (w.phase == Phase::CqlPublish) w.grant_seen = true;
            else if (w.phase == Phase::CqlWaitGrant) release(slot);
            else throw std::runtime_error("CQL worker is not awaiting a grant");
        } else {
            const size_t slot = msg.request & kWorkerMask;
            if (slot >= workers_.size() || !msg.other || request_node(msg.other) != peer)
                throw std::runtime_error("invalid ShiftLock notification");
            auto& w = workers_[slot];
            if (w.request != msg.request || w.lock != msg.lock_id)
                throw std::runtime_error("ShiftLock notification does not name the current request");

            if (kind == Kind::Next && !w.successor &&
                (w.phase == Phase::ShiftEnqueue || w.phase == Phase::ShiftWaitGrant ||
                 w.phase == Phase::ShiftClear || w.phase == Phase::ShiftWaitSuccessor)) {
                w.successor = msg.other;
                if (w.phase == Phase::ShiftWaitSuccessor) shift_grant(slot);
            } else if (kind == Kind::Handoff && w.phase == Phase::ShiftWaitGrant &&
                       w.expected == msg.other) {
                release(slot);
            } else {
                throw std::runtime_error("unexpected ShiftLock notification");
            }
        }
    }

    Network& net_;
    NodeId self_, memory_;
    Layout layout_;
    std::vector<Worker> workers_;
    uint64_t* scratch_ = nullptr;
    size_t active_ = 0;
    Counters counters_;
    std::vector<Finished> finished_;
    std::vector<Message> local_messages_;
};

} // namespace lock::exclusive
