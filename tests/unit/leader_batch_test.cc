#include "lock/locks/leader_response_batch.h"
#include "lock/locks/handoff_state.h"
#include "lock/locks/mu_compact_log.h"
#include "lock/locks/handoff_layout.h"
#include "lock/locks/handoff_retirement_scanner.h"
#include <array>
#include <memory>
#include <stdexcept>
#include <vector>

namespace {
using namespace lock;
struct Write {
    NodeId peer;
    std::vector<uint64_t> words;
    size_t offset;
    WorkId end;
    size_t lane;
    std::vector<std::byte> records = {};
};
struct Send {
    NodeId peer;
    std::vector<Message> messages;
    WorkId end;
    size_t lane;
};
std::vector<Write> writes;
std::vector<Send> sends;
std::vector<std::pair<NodeId, size_t>> quarantined;
void require(bool condition) {
    if (!condition) throw std::runtime_error("leader batch regression failed");
}
template <typename F> void rejected(F fn) {
    bool failed = false;
    try { fn(); } catch (const std::exception&) { failed = true; }
    require(failed);
}
}

// Record real log/response engine calls without an RDMA adapter. Deliberately
// deliver completions in different orders across QPs, but FIFO within each QP.
namespace lock::rdma {
struct Transport::Impl {
    Config cfg;
    std::vector<uint64_t> words;
    explicit Impl(Config c) : cfg(std::move(c)),
        words((kLogOffset + 16 * 1024) / sizeof(uint64_t)) {}
};
Transport::Transport(Config c) : impl_(std::make_unique<Impl>(std::move(c))) {}
Transport::~Transport() = default;
void* Transport::at(size_t offset, size_t length) {
    const size_t bytes = impl_->words.size() * sizeof(uint64_t);
    if (offset > bytes || length > bytes - offset)
        throw std::out_of_range("fake log");
    return reinterpret_cast<char*>(impl_->words.data()) + offset;
}
bool Transport::peer_failed(NodeId) const { return false; }
void Transport::quarantine_replication_lane(NodeId peer, size_t lane) { quarantined.emplace_back(peer, lane); }
size_t Transport::memory_bytes() const { return impl_->cfg.memory_bytes; }
size_t Transport::remote_memory_bytes(NodeId) const { return memory_bytes(); }
NodeId Transport::self() const { return impl_->cfg.self; }
void Transport::write_inline_words(NodeId peer, std::span<const uint64_t> words,
                                   size_t offset, WorkId end, size_t lane) {
    writes.push_back({peer, {words.begin(), words.end()}, offset, end, lane});
}
void Transport::write_published_records(NodeId peer, std::span<const std::byte> records,
                                       size_t offset, size_t frontier, WorkId end, size_t lane) {
    writes.push_back({peer, {}, offset, 0, lane, {records.begin(), records.end()}});
    writes.push_back({peer, {end}, frontier, end, lane});
}
void Transport::send_batch(NodeId peer, std::span<const Message> messages,
                           WorkId end, size_t lane) {
    sends.push_back({peer, {messages.begin(), messages.end()}, end, lane});
}
} // namespace lock::rdma

namespace {
Message acquire(uint64_t sequence, LockId lock = 1) {
    return message(Kind::Acquire, 6, lock, make_request_id(6, sequence));
}
constexpr HandoffDeadline compact_deadline{50'000'000, 1'000, 10'000, 0, false, 1'000'000};

void test_compact_deadline() {
    const auto max_deadline = compact_deadline.epoch_ns + HandoffDeadline::max_offset_ns;
    require(compact_deadline.decode(compact_deadline.encode(max_deadline)) == max_deadline);
    const auto issued = compact_deadline.expires_at(2'000'999);
    require(issued == 52'000'000 && compact_deadline.decode(compact_deadline.encode(issued)) == issued);
    rejected([&] { compact_deadline.encode(max_deadline + 1'000); });
    rejected([&] { compact_deadline.encode(issued + 1); });
    rejected([&] { compact_deadline.decode(0); });
}
void test_progress() {
    ReplicationProgress p(4);
    p.posted(3); p.posted(8); p.posted(9);
    rejected([&] { p.completed(0, 8); }); // cannot skip an unobserved CQE
    p.completed(0, 3); p.completed(0, 8); p.completed(0, 9);
    require(p.committed() == 0); // leader plus one follower not enough
    p.completed(1, 3);
    require(p.committed() == 3);
    p.completed(2, 3); p.completed(2, 8);
    require(p.committed() == 8);
    p.completed(2, 9);
    require(p.committed() == 9);
    p.completed(3, 3);
    require(p.committed() == 9);
    rejected([&] { p.completed(3, 3); });

    ReplicationProgress slow(2);
    for (uint64_t i = 1; i <= ReplicationProgress::max_outstanding_batches; ++i) {
        require(slow.can_post());
        slow.posted(i);
        slow.completed(0, i);
        require(slow.committed() == i);
    }
    require(!slow.can_post()); // quorum progress does not recycle other SQs
    rejected([&] { slow.posted(513); });
    slow.completed(1, 1);
    require(slow.can_post());
    slow.posted(513);
}
void test_log(rdma::Transport& net) {
    MuCompactLog log(net, {1,2,3}, 4, 128, 1, 2);
    require(log.capacity() == 64 && log.available() == 4);
    const std::array first{acquire(1), acquire(2), acquire(3)};
    const std::array second{acquire(4)};
    log.append_batch(first);
    log.append_batch(second); // singleton immediately, no full-batch wait
    require(writes.size() == 4 && log.available() == 0);
    require(writes[0].words.size() == 3 && writes[0].end == 3);
    require(writes[0].words == writes[1].words);
    require(writes[0].offset == rdma::kLogOffset + 64 * 8);
    require(writes[2].offset == writes[0].offset + 24 && writes[2].end == 4);
    require(writes[2].lane == 1);
    require(!log.next_committed());
    log.on_write_complete(3, 3);
    for (size_t i = 0; i < first.size(); ++i) {
        auto item = log.next_committed();
        require(item && item->global_slot == 64 + i &&
               item->command.request == first[i].request);
        require(unpack_mu_command(writes[0].words[i]).request == first[i].request);
    }
    require(!log.next_committed());
    const std::array third{acquire(5), acquire(6), acquire(7)};
    log.append_batch(third); // ring wraps, physical log remains append-only
    require(writes[4].offset == writes[0].offset + 32);
    log.on_write_complete(2, 3); // slow follower of already applied prefix
    require(!log.next_committed());
    log.on_write_complete(2, 4);
    auto four = log.next_committed();
    require(four && four->command.request == second[0].request);
    require(!log.next_committed());
    log.on_write_complete(2, 7);
    for (auto& m : third) {
        auto item = log.next_committed();
        require(item && item->command.request == m.request);
    }
    require(!log.next_committed() && log.inflight() == 0);
    log.on_write_complete(3, 4); log.on_write_complete(3, 7);
    rejected([&] { log.on_write_complete(3, 7); });
    rejected([&] { log.on_write_complete(5, 7); });
}
void test_fixed_deadline_log(rdma::Transport& net) {
    for (size_t count : {1, 10, 11, 16}) {
        writes.clear();
        MuCompactLog log(net, {1, 2, 3}, 128, 128, 0, 1, compact_deadline, 4, 2);
        std::vector<Message> batch;
        for (size_t i = 0; i < count; ++i) {
            auto item = acquire(8 + i);
            item.deadline_ns = 5'000'000 + i * HandoffDeadline::tick_ns;
            batch.push_back(item);
        }
        log.append_batch(batch);
        require(!log.next_committed());
        require(writes.size() == 2 && writes.front().peer == 3);
        require(writes.front().records.size() == count * kHandoffDeadlineRecordBytes);
        require(writes.front().offset == handoff_deadline_record_offset(net.memory_bytes(), 4));
        require(writes.back().words == std::vector<uint64_t>({4 + count}));
        require(writes.back().offset == handoff_frontier_offset(net.memory_bytes()));
        log.on_write_complete(3, 4 + count);
        for (size_t i = 0; i < count; ++i) {
            const auto record = unpack_handoff_record(
                writes.front().records.data() + i * kHandoffDeadlineRecordBytes, compact_deadline);
            require(record.request == batch[i].request && record.deadline_ns == batch[i].deadline_ns);
            const auto committed = log.next_committed();
            require(committed && committed->global_slot == 4 + i &&
                    committed->command.request == batch[i].request &&
                    committed->command.deadline_ns == batch[i].deadline_ns);
        }
        require(!log.next_committed());
        rejected([&] { log.on_peer_failed(3); });
    }
    ReplicationProgress deadline(2, 0, 256);
    for (uint64_t end = 1; end <= 256; ++end) {
        deadline.posted(end);
        deadline.completed(0, end);
    }
    require(!deadline.can_post());
    deadline.completed(1, 1);
    require(deadline.can_post());
}

void test_fixed_lane_publication() {
    rdma::Config cfg;
    cfg.self = 1;
    cfg.memory_bytes = rdma::kLogOffset + kHandoffScratchReserve + 4096;
    rdma::Transport net(cfg);
    writes.clear();
    const size_t lanes = 2;
    const auto capacity = handoff_log_capacity(net.memory_bytes(), true, lanes);
    const CompactLaneLayout layout(capacity, 1, lanes);
    MuCompactLog log(net, {1, 2, 3}, 8, capacity, 1, lanes, compact_deadline, 3);
    auto item = acquire(1, 1);
    item.deadline_ns = 5'000'000;
    log.append_batch({&item, 1});
    require(writes.size() == 4);
    for (size_t i = 0; i < writes.size(); i += 2) {
        require(writes[i].lane == 1 && writes[i + 1].lane == 1);
        require(writes[i].offset ==
                handoff_deadline_record_offset(net.memory_bytes(), layout.global_slot(3), lanes));
        require(writes[i + 1].offset == handoff_frontier_offset(net.memory_bytes(), 1, lanes));
        require(writes[i + 1].words == std::vector<uint64_t>{4});
    }
    log.on_write_complete(3, 4);
    require(log.next_committed()->global_slot == layout.global_slot(3));
}

void test_coalesced_frontier(rdma::Transport& net) {
    writes.clear();
    constexpr size_t count = MuCompactLog::max_publication;
    MuCompactLog log(net, {1, 2, 3}, count, 128, 0, 1, compact_deadline, 0, 0, count);
    std::array<Message, count> records;
    for (size_t i = 0; i < count; ++i) {
        records[i] = acquire(i + 1);
        records[i].deadline_ns = 5'000'000;
    }
    log.append_batch(records);
    require(writes.size() == 4 && log.available() == 0);
    for (size_t i = 0; i < writes.size(); i += 2) {
        require(writes[i].records.size() == 3 * rdma::kInlineWriteBytes);
        require(writes[i + 1].end == count && writes[i + 1].peer == writes[i].peer);
    }
    rejected([&] { log.on_write_complete(2, count / 2); });
    require(!log.next_committed());
    log.on_write_complete(2, count);
    for (const auto& record : records)
        require(log.next_committed()->command.request == record.request);
    require(!log.next_committed());
}

void test_stalled_follower_isolation(rdma::Transport& net, size_t publication_limit, uint64_t credits) {
    quarantined.clear();
    MuCompactLog log(net, {1, 2, 3}, 256, 512, 0, 1, compact_deadline, 0, 0, publication_limit);
    auto append = [&](uint64_t index) {
        auto item = acquire(index);
        item.deadline_ns = 5'000'000;
        log.append_batch({&item, 1});
    };
    for (uint64_t end = 1; end <= credits; ++end) append(end);
    const auto start = MuCompactLog::Clock::time_point{};
    const auto timeout = MuCompactLog::follower_stall_timeout;
    // Exclusion is impossible while the surviving follower has no published copy.
    require(!log.isolate_stalled_follower(start));
    require(!log.isolate_stalled_follower(start + 2 * timeout));
    for (uint64_t end = 1; end <= credits; ++end) {
        log.on_write_complete(3, end);
        require(log.next_committed().has_value());
    }
    const auto armed = start + 2 * timeout;
    require(log.available() == 0 && !log.isolate_stalled_follower(armed));

    // A late CQE is progress and resets the grace period.
    log.on_write_complete(2, 1);
    append(credits + 1);
    log.on_write_complete(3, credits + 1);
    require(log.next_committed().has_value());
    const auto rearmed = armed + timeout;
    require(!log.isolate_stalled_follower(rearmed));
    require(!log.isolate_stalled_follower(rearmed + timeout / 2));
    require(log.isolate_stalled_follower(rearmed + timeout) == 2);
    require(quarantined == std::vector<std::pair<NodeId, size_t>>({{2, 0}}));
    require(log.available() > 0);
    const auto previous = writes.size();
    append(credits + 2);
    require(writes.size() == previous + 2 && writes.back().peer == 3);
    require(!log.next_committed());
    log.on_write_complete(3, credits + 2);
    require(log.next_committed().has_value());
    rejected([&] { log.on_peer_failed(3); });
}

void test_expired_middle_request() {
    const HandoffDeadline time{100, 2, 3, 0};
    require(time.can_start(94, 100) && !time.can_start(95, 100));
    require(!time.expired(101, 100) && time.expired(102, 100));
    HandoffState state(2, 4, false, time);
    std::array<RequestId, 3> markers{};
    for (size_t i = 0; i < markers.size(); ++i) {
        auto item = acquire(i + 1);
        item.deadline_ns = i == 1 ? 100 : 300;
        state.admit(item);
        auto actions = state.committed({i, item});
        require(actions.front().message.other == (i ? acquire(i).request : 0));
    }
    auto read = [&](uint64_t slot) { return markers.at(slot); };
    auto write = [&](uint64_t slot, RequestId id) { markers.at(slot) = id; };
    auto step = state.retire(read, 102, write);
    require(markers[1] == acquire(2).request && step.expired.size() == 1 && step.actions.empty());
    markers[0] = acquire(1).request;
    step = state.retire(read, 103, write);
    require(step.actions.size() == 3);
    require(message_kind(step.actions.back().message) == Kind::Grant);
    require(step.actions.back().message.request == acquire(3).request);
    require(state.retire(read, 104, write).actions.empty());
}

void test_retirement_scan_hints() {
    HandoffState state(4, 4, false, {100, 2, 3, 30}, true);
    HandoffRetirementScanner scanner(4, 1, 2);
    std::array<uint64_t, 3> markers{};
    const auto read = [&](uint64_t slot) { return markers.at(slot); };
    const auto write = [&](uint64_t slot, RequestId id) { markers.at(slot) = id; };
    for (size_t i = 0; i < markers.size(); ++i) {
        auto request = acquire(i + 1);
        request.deadline_ns = i == 1 ? 100 : 200 + i;
        state.admit(request);
        state.committed({i, request});
    }
    scanner.watch(1, state.retirement_watch(1));
    auto retire_hint = [&](uint64_t now) {
        LockId key;
        require(scanner.try_pop(key) && key == 1);
        auto outcome = state.retire_lock(key, read, now, write);
        scanner.watch(key, state.retirement_watch(key));
        scanner.done(key);
        require(!scanner.try_pop(key));
        return outcome;
    };
    LockId unused;
    scanner.scan(markers, 101);
    require(!scanner.try_pop(unused));
    scanner.scan(markers, 102);
    scanner.scan(markers, 102); // Coalesce duplicate hints.
    auto expired = retire_hint(102);
    require(expired.expired.size() == 1 && expired.expired[0].first == 1 && expired.actions.empty());
    markers[0] = acquire(1).request;
    scanner.scan(markers, 105);
    require(retire_hint(105).actions.size() == 2);
    scanner.scan(markers, 134);
    require(!scanner.try_pop(unused));
    scanner.scan(markers, 135);
    const auto grant = retire_hint(135);
    require(grant.actions.size() == 1 && message_kind(grant.actions[0].message) == Kind::Grant);
    markers[2] = acquire(3).request;
    scanner.scan(markers, 136);
    // The targeted commit check can retire a lock before an old hint is used.
    require(state.retire_lock(1, read, 136, write).actions.size() == 1);
    require(retire_hint(136).actions.empty());
    scanner.scan(markers, 300);
    require(!scanner.try_pop(unused));
}

void test_timed_release_acks(rdma::Transport& net) {
    sends.clear();
    LeaderResponseBatch batch(net, 1, {6}, 1, 2, 8, false, true, true);
    SpscQueue<Action> queue;
    const auto first = make_request_id(6, 1), second = make_request_id(6, 2);
    const auto now = LeaderResponseBatch::Clock::time_point{} + std::chrono::seconds(1);
    require(queue.try_push({6, message(Kind::Next, 0, 1, first)}));
    require(queue.try_push({6, message(Kind::ReleaseAck, 0, 1, first)}));
    require(batch.drain(queue, now) == 1);
    require(message_kind(sends.back().messages.front()) == Kind::Next);
    require(queue.try_push({6, message(Kind::ReleaseAck, 0, 1, second)}));
    require(batch.drain(queue, now + LeaderResponseBatch::release_ack_delay / 2) == 0);
    require(batch.drain(queue, now + LeaderResponseBatch::release_ack_delay) == 1);
    const auto& ack = sends.back().messages.front();
    const auto ids = decode_retirement_gc(ack, 6, 1);
    require(ack.flags == 2 && ids[0] == first && ids[1] == second);
}

void test_gc_responses(rdma::Transport& net) {
    sends.clear();
    LeaderResponseBatch batch(net, 1, {6,7}, 1, 2, 8, true);
    SpscQueue<Action, 1024> queue;
    auto add = [&](NodeId peer, Kind kind, uint64_t seq) {
        require(queue.try_push({peer, message(kind, 0, 1, make_request_id(peer, seq))}));
    };
    add(6, Kind::Order, 10);
    for (uint64_t i = 1; i <= 6; ++i) add(6, Kind::ReleaseAck, i);
    add(7, Kind::ReleaseAck, 11);
    add(6, Kind::Next, 12);
    require(batch.drain(queue) == 5 && queue.size() == 0);
    require(sends.size() == 2 && sends[0].messages.size() == 4);
    const auto& ms = sends[0].messages;
    require(message_kind(ms[0]) == Kind::Order);
    auto ids = decode_retirement_gc(ms[1], 6, 1);
    require(ms[1].flags == 5 && ids[4] == make_request_id(6, 5));
    require(message_kind(ms[2]) == Kind::Next);
    ids = decode_retirement_gc(ms[3], 6, 1);
    require(ms[3].flags == 1 && ids[0] == make_request_id(6, 6));
    require(decode_retirement_gc(sends[1].messages[0], 7, 1)[0] == make_request_id(7, 11));
    batch.completed(6, 4); batch.completed(7, 1);
    sends.clear();
}
void test_responses(rdma::Transport& net) {
    const std::vector<NodeId> clients{6,7};
    LeaderResponseBatch batch(net, 1, clients, 1, 2, 8);
    SpscQueue<Action, 1024> queue;
    auto add = [&](NodeId peer, Kind kind, uint64_t sequence) {
        bool ok = queue.try_push({peer, message(kind, 0, 1, make_request_id(peer, sequence))});
        require(ok);
    };
    add(6, Kind::Next, 1); add(7, Kind::Order, 2); add(6, Kind::ReleaseAck, 1);
    require(batch.drain(queue) == 3 && sends.size() == 2);
    require(sends[0].peer == 6 && sends[0].end == 2 && sends[0].lane == 1);
    require(message_kind(sends[0].messages[0]) == Kind::Next);
    require(message_kind(sends[0].messages[1]) == Kind::ReleaseAck);
    require(sends[1].messages.size() == 1 && sends[1].messages[0].sender == 1);
    batch.completed(7, 1); batch.completed(6, 2);
    rejected([&] { batch.completed(6, 2); });
    for (size_t i = 0; i < LeaderResponseBatch::sq_credit; ++i)
        add(6, Kind::Order, i + 2);
    for (size_t i = 0; i < LeaderResponseBatch::sq_credit; i += 64)
        require(batch.drain(queue) == 64);
    add(6, Kind::Order, 1000); add(7, Kind::Order, 1001);
    require(batch.drain(queue) == 1); // peer 6 credit exhausted; peer 7 proceeds
    require(batch.drain(queue) == 0); // staged suffix retained
    batch.completed(6, 10);
    require(batch.drain(queue) == 1);
    require(sends.back().messages[0].request == make_request_id(6, 1000));
    require(queue.size() == 0);
}
}
int main() {
    lock::rdma::Config cfg; cfg.self = 1;
    lock::rdma::Transport net(cfg);
    test_progress();
    test_log(net);
    test_compact_deadline();
    test_fixed_deadline_log(net);
    test_coalesced_frontier(net);
    test_stalled_follower_isolation(net, 16, 256);
    test_stalled_follower_isolation(net, 32, 248);
    test_fixed_lane_publication();
    test_expired_middle_request();
    test_retirement_scan_hints();
    test_timed_release_acks(net);
    test_gc_responses(net);
    test_responses(net);
}
