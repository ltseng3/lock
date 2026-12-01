#include "lock/bench/exclusive_baselines.h"

#include <algorithm>
#include <array>
#include <cstddef>
#include <deque>
#include <stdexcept>

namespace {
using namespace lock;
using namespace lock::exclusive;
using rdma::Completion;
using rdma::CompletionKind;

void expect(bool ok, const char* reason) {
    if (!ok) throw std::runtime_error(reason);
}

enum class Verb { Cas, Faa, Dequeue, Read, Write, Send };
struct Work {
    Verb verb;
    NodeId from, to;
    WorkId id;
    size_t offset = 0;
    uint64_t expected = 0, value = 0;
    uint64_t* result = nullptr;
    std::span<uint64_t> prefetch{};
    size_t read_offset = 0;
    Message message{};
};

struct Fabric {
    explicit Fabric(Layout layout, size_t locks = 1) {
        for (auto& region : memory)
            region.resize(locks * layout.bytes_per_lock() / sizeof(uint64_t));
    }

    uint64_t& at(size_t offset, NodeId node = 1) {
        return memory.at(node).at((offset - rdma::kLogOffset) / sizeof(uint64_t));
    }
    bool pending(NodeId from, Verb verb) const {
        return std::any_of(work.begin(), work.end(), [=](const Work& w) {
            return w.from == from && w.verb == verb;
        });
    }
    void execute(NodeId from, Verb verb) {
        const auto it = std::find_if(work.begin(), work.end(), [=](const Work& w) {
            return w.from == from && w.verb == verb;
        });
        expect(it != work.end(), "requested verb was not posted");
        const auto w = *it;
        work.erase(it);
        Completion result{CompletionKind::Send, w.to, w.id};
        switch (verb) {
        case Verb::Cas:
            result.kind = CompletionKind::CompareSwap;
            *w.result = at(w.offset, w.to);
            if (*w.result == w.expected) at(w.offset, w.to) = w.value;
            break;
        case Verb::Faa:
        case Verb::Dequeue:
            result.kind = verb == Verb::Faa ? CompletionKind::FetchAdd : CompletionKind::Read;
            *w.result = at(w.offset, w.to);
            at(w.offset, w.to) += w.value;
            for (size_t i = 0; i < w.prefetch.size(); ++i)
                w.prefetch[i] = at(w.read_offset + i * sizeof(uint64_t), w.to);
            break;
        case Verb::Read:
            result.kind = CompletionKind::Read;
            *w.result = at(w.offset, w.to);
            break;
        case Verb::Write:
            result.kind = CompletionKind::Write;
            at(w.offset, w.to) = w.value;
            break;
        case Verb::Send:
            events[w.to].push_back({CompletionKind::Receive, w.from, 0, 0, w.message});
            return;
        }
        events[from].push_back(result);
    }

    template<class Client>
    void deliver(NodeId node, CompletionKind kind, Client& client) {
        auto& queue = events.at(node);
        const auto it = std::find_if(queue.begin(), queue.end(), [=](const Completion& c) {
            return c.kind == kind;
        });
        expect(it != queue.end(), "requested completion is not available");
        const auto c = *it;
        queue.erase(it);
        client.handle(c);
        client.drain_local();
    }

    std::array<std::vector<uint64_t>, 6> memory;
    std::deque<Work> work;
    std::array<std::deque<Completion>, 6> events;
};

struct Network {
    Fabric& fabric;
    NodeId node;
    std::vector<uint64_t> scratch;

    NodeId self() const { return node; }
    void* allocate(size_t bytes, size_t) {
        scratch.resize(bytes / sizeof(uint64_t));
        return scratch.data();
    }
    void compare_swap(NodeId dest, uint64_t* result, size_t offset,
                      uint64_t expected, uint64_t desired, WorkId id) {
        fabric.work.push_back({Verb::Cas, node, dest, id, offset, expected, desired, result});
    }
    void fetch_add(NodeId dest, uint64_t* result, size_t offset, uint64_t add, WorkId id) {
        fabric.work.push_back({Verb::Faa, node, dest, id, offset, 0, add, result});
    }
    void fetch_add_read(NodeId dest, uint64_t* result, size_t offset, uint64_t add,
                        std::span<uint64_t> prefetch, size_t read_offset, WorkId id) {
        fabric.work.push_back({Verb::Dequeue, node, dest, id, offset, 0, add, result,
                               prefetch, read_offset});
    }
    void read_word(NodeId dest, uint64_t* result, size_t offset, WorkId id) {
        fabric.work.push_back({Verb::Read, node, dest, id, offset, 0, 0, result});
    }
    bool write_inline(NodeId dest, uint64_t value, size_t offset, WorkId id) {
        fabric.work.push_back({Verb::Write, node, dest, id, offset, 0, value});
        return true;
    }
    void send(NodeId dest, const Message& msg, WorkId id, bool) {
        Work item{Verb::Send, node, dest, id};
        item.message = msg;
        fabric.work.push_back(item);
    }
};

template<Protocol protocol>
struct Trial {
    explicit Trial(bool full_ring = false, uint32_t retry_base_ns = 0, bool sharded = false)
        : layout(protocol, 2, full_ring), fabric(layout, 2), a{fabric, 2, {}}, b{fabric, 3, {}},
          shards(sharded ? MemoryShards({1, 4, 5}) : MemoryShards({1})), lock(sharded ? 5 : 0),
          first(a, shards, 1, layout, retry_base_ns), second(b, shards, 1, layout, retry_base_ns) {}

    Layout layout;
    Fabric fabric;
    Network a, b;
    MemoryShards shards;
    LockId lock;
    Client<protocol, Network> first, second;

    void submit_first() { first.submit(0, lock, Clock::now()); }
    void submit_second() { second.submit(0, lock, Clock::now()); }
};

template<Protocol protocol>
void sharded_round_trips() {
    const MemoryShards shards({3, 1, 2});
    const Layout layout(protocol, 2);
    Fabric fabric(layout, 2);
    Network net{fabric, 4, {}};
    Client<protocol, Network> client(net, shards, 1, layout);
    constexpr auto acquire = protocol == Protocol::DecLock ? Verb::Faa : Verb::Cas;
    constexpr auto acquire_cqe = protocol == Protocol::DecLock
        ? CompletionKind::FetchAdd : CompletionKind::CompareSwap;
    constexpr auto release = protocol == Protocol::DecLock ? Verb::Dequeue : Verb::Cas;
    constexpr auto release_cqe = protocol == Protocol::DecLock
        ? CompletionKind::Read : CompletionKind::CompareSwap;
    const std::array<NodeId, 3> expected{3, 1, 2};
    expect(shards.lock_count(5, 0) == 2 && shards.lock_count(5, 1) == 2 &&
           shards.lock_count(5, 2) == 1, "uneven shard size is incorrect");
    for (size_t i = 0; i < expected.size(); ++i) {
        client.submit(0, static_cast<LockId>(3 + i), Clock::now());
        expect(fabric.work.front().to == expected[i] && fabric.work.front().offset == layout.header(1),
               "acquire did not use the expected shard and local offset");
        fabric.execute(4, acquire);
        fabric.deliver(4, acquire_cqe, client);
        expect(fabric.work.front().to == expected[i] && fabric.work.front().offset == layout.header(1),
               "release did not use the same shard");
        if constexpr (protocol == Protocol::DecLock)
            expect(fabric.work.front().read_offset == layout.entry(1, 1),
                   "release did not target the shard-local successor slot");
        fabric.execute(4, release);
        fabric.deliver(4, release_cqe, client);
        expect(client.finished().size() == 1 && client.finished().front().memory == expected[i],
               "completed pair was attributed to the wrong shard");
        client.clear_finished();
    }
}

template<Protocol protocol>
void local_cohort_bounds_and_reuses_remote_ownership() {
    const MemoryShards shards({1, 2, 3});
    const Layout layout(protocol, 5);
    Fabric fabric(layout);
    Network net{fabric, 4, {}};
    Client<protocol, Network, true> client(net, shards, 5, layout, 0, 1, 3, 3);
    constexpr auto acquire = protocol == Protocol::DecLock ? Verb::Faa : Verb::Cas;
    constexpr auto acquire_cqe = protocol == Protocol::DecLock
        ? CompletionKind::FetchAdd : CompletionKind::CompareSwap;
    constexpr auto release = protocol == Protocol::DecLock ? Verb::Dequeue : Verb::Cas;
    constexpr auto release_cqe = protocol == Protocol::DecLock
        ? CompletionKind::Read : CompletionKind::CompareSwap;

    for (size_t slot = 0; slot < 4; ++slot) client.submit(slot, 2, Clock::now());
    expect(fabric.work.size() == 1 && fabric.work.front().to == 3,
           "local waiters issued competing remote requests");
    fabric.execute(4, acquire);
    fabric.deliver(4, acquire_cqe, client);
    expect(client.finished().size() == 2 && client.active() == 2,
           "one grant did not run exactly the configured local cohort");
    for (size_t i = 0; i < 2; ++i) {
        const auto& pair = client.finished()[i];
        expect(pair.local && pair.worker == i + 1 && pair.memory == 3,
               "local waiters did not finish in FIFO order on the correct shard");
    }
    client.clear_finished();
    client.submit(4, 2, Clock::now());
    expect(fabric.work.size() == 1 && fabric.work.front().verb == release,
           "late arrival accrued new remote work while the representative was releasing");

    fabric.execute(4, release);
    fabric.deliver(4, release_cqe, client);
    expect(client.finished().size() == 1 && !client.finished().front().local &&
           fabric.work.size() == 1 && fabric.work.front().id == 4,
           "oldest remaining waiter did not start a new remote acquisition");
    client.clear_finished();
    fabric.execute(4, acquire);
    fabric.deliver(4, acquire_cqe, client);
    expect(client.finished().size() == 1 && client.finished().front().local &&
           client.finished().front().worker == 4, "next cohort lost its local waiter");
    client.clear_finished();
    fabric.execute(4, release);
    fabric.deliver(4, release_cqe, client);
    expect(client.active() == 0 && client.finished().size() == 1 &&
           client.counters().local_pairs == 3 && client.counters().peer_sends == 0,
           "local cohort accounting was incorrect");
    const auto& counters = client.counters();
    if constexpr (protocol == Protocol::DecLock)
        expect(counters.faa == 4 && counters.reads == 2, "unexpected CQL remote verbs");
    else
        expect(counters.cas == 4, "unexpected ShiftLock remote verbs");
}

template<Protocol protocol>
void local_cohort_releases_to_remote_waiter() {
    const MemoryShards shards({1, 2, 3});
    const Layout layout(protocol, 3);
    Fabric fabric(layout);
    Network local{fabric, 4, {}}, remote{fabric, 5, {}};
    Client<protocol, Network, true> first(local, shards, 2, layout, 0, 1, 3, 2);
    Client<protocol, Network> second(remote, shards, 1, layout);
    first.submit(0, 2, Clock::now());
    first.submit(1, 2, Clock::now());
    second.submit(0, 2, Clock::now());

    if constexpr (protocol == Protocol::DecLock) {
        fabric.execute(4, Verb::Faa);
        fabric.execute(5, Verb::Faa);
        fabric.deliver(5, CompletionKind::FetchAdd, second);
        fabric.execute(5, Verb::Write);
        fabric.deliver(5, CompletionKind::Write, second);
        fabric.deliver(4, CompletionKind::FetchAdd, first);
        fabric.execute(4, Verb::Dequeue);
        fabric.deliver(4, CompletionKind::Read, first);
    } else {
        fabric.execute(4, Verb::Cas);
        for (int i = 0; i < 2; ++i) {
            fabric.execute(5, Verb::Cas);
            fabric.deliver(5, CompletionKind::CompareSwap, second);
        }
        fabric.execute(5, Verb::Send);
        fabric.deliver(4, CompletionKind::Receive, first);
        fabric.deliver(4, CompletionKind::CompareSwap, first);
    }

    expect(first.finished().size() == 2 && first.finished().front().local &&
           second.finished().empty(), "remote handoff skipped the queued local request");
    fabric.execute(4, Verb::Send);
    fabric.deliver(5, CompletionKind::Receive, second);
    if constexpr (protocol == Protocol::DecLock) {
        fabric.execute(5, Verb::Dequeue);
        fabric.deliver(5, CompletionKind::Read, second);
    } else {
        fabric.execute(5, Verb::Cas);
        fabric.deliver(5, CompletionKind::CompareSwap, second);
    }
    expect(second.finished().size() == 1 && !second.finished().front().local &&
           first.active() == 0 && second.active() == 0, "remote handoff did not drain");
}

void local_readers_hold_cql_until_last_completion() {
    const MemoryShards shards({1, 2, 3});
    const Layout layout(Protocol::DecLock, 4, false, true);
    Fabric fabric(layout);
    Network net{fabric, 4, {}};
    Client<Protocol::DecLock, Network, true, true> client(net, shards, 4, layout, 0, 1, 3, 4);
    constexpr LockId lock = 2;
    const auto address = layout.value_offset(layout.header(0));
    client.submit(0, lock, Clock::now(), Access::Read);
    client.submit(1, lock, Clock::now(), Access::Read);
    client.submit(2, lock, Clock::now(), Access::Write);
    client.submit(3, lock, Clock::now(), Access::Read);
    expect(fabric.work.size() == 1 && fabric.work.front().verb == Verb::Faa,
           "local requests did not share one admission queue");
    fabric.execute(4, Verb::Faa);
    fabric.deliver(4, CompletionKind::FetchAdd, client);
    expect(fabric.work.size() == 2, "a reader behind the writer entered the active batch");
    for (const auto& w : fabric.work)
        expect(w.verb == Verb::Read && w.to == 3 && w.offset == address,
               "local readers did not share the sharded value");
    fabric.execute(4, Verb::Read);
    fabric.deliver(4, CompletionKind::Read, client);
    expect(client.finished().empty() && !fabric.pending(4, Verb::Dequeue) &&
           (fabric.at(layout.header(0), 3) & kRouteMask) == 1,
           "representative released CQL while another reader was active");
    fabric.execute(4, Verb::Read);
    fabric.deliver(4, CompletionKind::Read, client);
    expect(client.finished().size() == 1 && client.finished().front().worker == 1 &&
           client.finished().front().local && !fabric.pending(4, Verb::Faa),
           "writer started before the reader cohort released");
    fabric.execute(4, Verb::Dequeue);
    fabric.deliver(4, CompletionKind::Read, client);
    expect(fabric.work.size() == 1 && fabric.work.front().id == 3,
           "writer did not get the next remote acquisition");
    fabric.execute(4, Verb::Faa);
    fabric.deliver(4, CompletionKind::FetchAdd, client);
    expect(fabric.work.size() == 1 && fabric.work.front().verb == Verb::Write,
           "writer did not execute alone");
    fabric.execute(4, Verb::Write);
    fabric.deliver(4, CompletionKind::Write, client);
    fabric.execute(4, Verb::Dequeue);
    fabric.deliver(4, CompletionKind::Read, client);
    fabric.execute(4, Verb::Faa);
    fabric.deliver(4, CompletionKind::FetchAdd, client);
    fabric.execute(4, Verb::Read);
    expect(net.scratch[3 * layout.scratch_words()] == fabric.at(address, 3) &&
           fabric.at(address, 3) != 0, "reader did not observe the preceding protected write");
    fabric.deliver(4, CompletionKind::Read, client);
    fabric.execute(4, Verb::Dequeue);
    fabric.deliver(4, CompletionKind::Read, client);
    const auto& counters = client.counters();
    expect(!client.active() && client.finished().size() == 4 &&
           counters.faa == 6 && counters.local_pairs == 1 &&
           counters.protected_reads == 3 && counters.protected_writes == 1,
           "mixed local workload did not drain or report exactly one completion per request");
}

void sealed_reader_batch_hands_off_to_remote_writer() {
    const MemoryShards shards({1, 2, 3});
    const Layout layout(Protocol::DecLock, 5, false, true);
    Fabric fabric(layout);
    Network local{fabric, 4, {}}, remote{fabric, 5, {}};
    Client<Protocol::DecLock, Network, true, true> first(local, shards, 4, layout, 0, 1, 3, 2);
    Client<Protocol::DecLock, Network, true, true> second(remote, shards, 1, layout, 0, 1, 3, 1);
    for (size_t i = 0; i < 3; ++i)
        first.submit(i, 2, Clock::now(), Access::Read);
    second.submit(0, 2, Clock::now(), Access::Write);
    fabric.execute(4, Verb::Faa);
    fabric.execute(5, Verb::Faa);
    fabric.deliver(5, CompletionKind::FetchAdd, second);
    fabric.execute(5, Verb::Write); // Publish the writer's queue entry.
    fabric.deliver(5, CompletionKind::Write, second);
    fabric.deliver(4, CompletionKind::FetchAdd, first);
    expect(fabric.work.size() == 2, "local batch exceeded its cap");
    first.submit(3, 2, Clock::now(), Access::Read);
    expect(fabric.work.size() == 2, "new reader joined a sealed batch");

    fabric.execute(4, Verb::Read);
    fabric.deliver(4, CompletionKind::Read, first);
    expect(!fabric.pending(4, Verb::Dequeue) && !fabric.pending(4, Verb::Send) &&
           !fabric.pending(5, Verb::Write), "remote writer advanced while a local reader was active");
    fabric.execute(4, Verb::Read);
    fabric.deliver(4, CompletionKind::Read, first);
    fabric.execute(4, Verb::Dequeue);
    fabric.deliver(4, CompletionKind::Read, first);
    fabric.execute(4, Verb::Send);
    fabric.deliver(5, CompletionKind::Receive, second);
    expect(fabric.pending(5, Verb::Write), "remote writer did not get the lock after local readers drained");

    fabric.execute(4, Verb::Faa);
    fabric.deliver(4, CompletionKind::FetchAdd, first);
    fabric.execute(4, Verb::Write); // Publish the next local batch's ticket.
    fabric.deliver(4, CompletionKind::Write, first);
    expect(!fabric.pending(4, Verb::Read), "new batch entered while remote writer held the lock");
    fabric.execute(5, Verb::Write); // Complete the actual protected write.
    fabric.deliver(5, CompletionKind::Write, second);
    fabric.execute(5, Verb::Dequeue);
    fabric.deliver(5, CompletionKind::Read, second);
    fabric.execute(5, Verb::Send);
    fabric.deliver(4, CompletionKind::Receive, first);
    expect(fabric.work.size() == 2, "next local batch did not admit both remaining readers");
    for (int i = 0; i < 2; ++i) {
        fabric.execute(4, Verb::Read);
        fabric.deliver(4, CompletionKind::Read, first);
    }
    fabric.execute(4, Verb::Dequeue);
    fabric.deliver(4, CompletionKind::Read, first);
    expect(!first.active() && !second.active() && first.finished().size() == 4 &&
           second.finished().size() == 1 && first.counters().local_pairs == 2 &&
           second.counters().protected_writes == 1, "cross-host exchange did not drain");
}

void uncontended_paths() {
    for (const bool full_ring : {false, true}) {
        Trial<Protocol::DecLock> cql(full_ring);
        cql.submit_first();
        cql.fabric.execute(2, Verb::Faa);
        cql.fabric.deliver(2, CompletionKind::FetchAdd, cql.first);
        const auto& release = cql.fabric.work.front();
        const size_t expected_offset = full_ring ? cql.layout.entry(0, 0) : cql.layout.entry(0, 1);
        expect(release.verb == Verb::Dequeue && release.read_offset == expected_offset,
               "CQL did not prefetch the expected slot");
        cql.fabric.execute(2, Verb::Dequeue);
        cql.fabric.deliver(2, CompletionKind::Read, cql.first);
        const auto fc = cql.first.counters();
        expect(cql.first.finished().size() == 1 && fc.faa == 2 && fc.reads == 1 &&
               fc.read_bytes == (full_ring ? 16 : 8) && !fc.writes && !fc.peer_sends,
               "incorrect uncontended CQL verbs");
    }

    Trial<Protocol::ShiftLock> shift(false, 1000);
    shift.submit_first();
    for (int i = 0; i < 2; ++i) {
        shift.fabric.execute(2, Verb::Cas);
        shift.fabric.deliver(2, CompletionKind::CompareSwap, shift.first);
    }
    const auto sc = shift.first.counters();
    expect(shift.first.finished().size() == 1 && sc.cas == 2 &&
           !sc.enqueue_retries && !sc.peer_sends, "incorrect uncontended ShiftLock verbs");
}

void cql_delayed_publication() {
    Trial<Protocol::DecLock> t(false, 0, true);
    auto& f = t.fabric;
    const auto [home, local] = t.shards.locate(t.lock);
    f.at(t.layout.header(local), home) = uint64_t{2} << kRouteBits;
    f.at(t.layout.entry(local, 3), home) = (uint64_t{1} << kRouteBits) | (uint64_t{3} << 8);

    t.submit_first();
    f.execute(2, Verb::Faa);
    f.deliver(2, CompletionKind::FetchAdd, t.first);
    t.submit_second();
    f.execute(3, Verb::Faa);
    f.deliver(3, CompletionKind::FetchAdd, t.second);
    f.execute(2, Verb::Dequeue);
    f.deliver(2, CompletionKind::Read, t.first);
    expect(t.first.counters().refetches == 1 && !f.pending(2, Verb::Send),
           "old CQL slot was mistaken for the successor");
    f.execute(2, Verb::Read);
    f.deliver(2, CompletionKind::Read, t.first);
    expect(t.first.counters().refetches == 2, "unpublished CQL slot was not refetched");
    f.execute(3, Verb::Write);
    f.execute(2, Verb::Read);
    f.deliver(2, CompletionKind::Read, t.first);
    f.execute(2, Verb::Send);
    f.deliver(3, CompletionKind::Receive, t.second);
    expect(!f.pending(3, Verb::Dequeue), "CQL worker reused its slot before the publish CQE");
    f.deliver(3, CompletionKind::Write, t.second);
    f.execute(3, Verb::Dequeue);
    f.deliver(3, CompletionKind::Read, t.second);
    expect(t.first.finished().size() == 1 && t.second.finished().size() == 1 &&
           f.at(t.layout.header(local), home) == (uint64_t{4} << kRouteBits),
           "CQL failed to transfer and drain");
}

void shift_delayed_successor(bool notify_early, uint32_t retry_base_ns) {
    Trial<Protocol::ShiftLock> t(false, retry_base_ns, true);
    auto& f = t.fabric;
    const auto [home, local] = t.shards.locate(t.lock);
    t.submit_first();
    f.execute(2, Verb::Cas);
    if (!notify_early) f.deliver(2, CompletionKind::CompareSwap, t.first);

    t.submit_second();
    const auto before_failure = Clock::now();
    f.execute(3, Verb::Cas);
    f.deliver(3, CompletionKind::CompareSwap, t.second);
    if (retry_base_ns) {
        t.second.progress_retries(before_failure);
        expect(!f.pending(3, Verb::Cas), "paced retry posted before the deadline");
        t.second.progress_retries(Clock::now() + std::chrono::milliseconds(1));
    }
    expect(f.pending(3, Verb::Cas) && f.work.back().verb == Verb::Cas && f.work.back().expected == f.at(t.layout.header(local), home),
           "retry did not reuse the returned tail");
    f.execute(3, Verb::Cas);
    f.deliver(3, CompletionKind::CompareSwap, t.second);
    expect(t.second.counters().enqueue_retries == 1, "missing ShiftLock CAS retry");

    if (!notify_early) {
        f.execute(2, Verb::Cas);
        f.deliver(2, CompletionKind::CompareSwap, t.first);
        expect(t.first.counters().clear_misses == 1 && t.first.finished().empty(),
               "ShiftLock owner did not wait for delayed Successor");
    }
    f.execute(3, Verb::Send);
    f.deliver(2, CompletionKind::Receive, t.first);
    if (notify_early) {
        expect(!f.pending(2, Verb::Send), "ShiftLock granted before acquiring");
        f.deliver(2, CompletionKind::CompareSwap, t.first);
        expect(!f.pending(2, Verb::Cas), "known successor triggered a tail-clear CAS");
    }
    f.execute(2, Verb::Send);
    f.deliver(3, CompletionKind::Receive, t.second);
    f.execute(3, Verb::Cas);
    f.deliver(3, CompletionKind::CompareSwap, t.second);
    expect(t.first.finished().size() == 1 && t.second.finished().size() == 1 &&
           f.at(t.layout.header(local), home) == 0, "ShiftLock failed to transfer and drain");
}
} // namespace

int main() {
    sharded_round_trips<Protocol::DecLock>();
    sharded_round_trips<Protocol::ShiftLock>();
    uncontended_paths();
    local_readers_hold_cql_until_last_completion();
    sealed_reader_batch_hands_off_to_remote_writer();
    local_cohort_bounds_and_reuses_remote_ownership<Protocol::DecLock>();
    local_cohort_bounds_and_reuses_remote_ownership<Protocol::ShiftLock>();
    local_cohort_releases_to_remote_waiter<Protocol::DecLock>();
    local_cohort_releases_to_remote_waiter<Protocol::ShiftLock>();
    cql_delayed_publication();
    shift_delayed_successor(false, 0);
    shift_delayed_successor(false, 1000);
    shift_delayed_successor(true, 1000);
}
