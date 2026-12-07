// Included in upstream Tree.cpp to use Sherman's native lock and page helpers.
#include <stdexcept>

GlobalAddress Tree::trial_leaf(Key key, bool lookup, CoroContext *ctx) {
  const int slot = ctx ? ctx->coro_id : 0;
  GlobalAddress address = get_root_ptr(ctx, slot);
  if (!lookup) return address;
  // The fixture is static while timing. Follow internal nodes and stop at
  // the parent so updates read the leaf under ownership.
  for (size_t step = 0; step < 1024; ++step) {
    SearchResult result{};
    if (!page_search(address, key, result, ctx, slot) || result.is_leaf)
      throw std::runtime_error("unexpected Sherman fixture topology");
    if (result.slibing != GlobalAddress::Null()) {
      address = result.slibing;
      continue;
    }
    if (result.next_level == GlobalAddress::Null())
      throw std::runtime_error("Sherman fixture internal node has no child");
    if (result.level == 1) return result.next_level;
    address = result.next_level;
  }
  throw std::runtime_error("Sherman fixture traversal exceeded tree height");
}

uint64_t Tree::trial_lock_stripe(GlobalAddress leaf) {
  return CityHash64(reinterpret_cast<const char *>(&leaf), sizeof(leaf)) %
         define::kNumOfLock;
}

bool Tree::trial_local_waiter(uint64_t &slot) {
  if (hot_wait_queue.empty()) return false;
  slot = hot_wait_queue.front();
  hot_wait_queue.pop();
  return true;
}

void Tree::trial_increment(GlobalAddress leaf, Key key, bool native, bool split,
                           const std::function<void()> &acquire,
                           const std::function<void()> &release,
                           CoroContext *ctx) {
  const int slot = ctx ? ctx->coro_id : 0;
  auto &buffer = dsm->get_rbuf(slot);
  auto *cas = buffer.get_cas_buffer();
  auto *data = buffer.get_page_buffer();
  GlobalAddress lock_address{};
  lock_address.nodeID = leaf.nodeID;
  lock_address.offset = trial_lock_stripe(leaf) * sizeof(uint64_t);
  const auto tag = dsm->getThreadTag();
  if (native)
    try_lock_addr(lock_address, tag, cas, ctx, slot);
  else
    acquire();
  dsm->read_sync(data, leaf, kLeafPageSize, ctx);
  auto *page = reinterpret_cast<LeafPage *>(data);
  if (page->hdr.level || key < page->hdr.lowest || key >= page->hdr.highest ||
      !page->check_consistent())
    throw std::runtime_error("unexpected protected Sherman leaf");

  for (auto &record : page->records) {
    if (record.key != key || record.value == kValueNull) continue;
    if (record.f_version != record.r_version)
      throw std::runtime_error("incomplete Sherman record");
    ++record.value;
    ++record.f_version;
    record.r_version = record.f_version;
    auto *payload = reinterpret_cast<char *>(&record);
    const auto address = GADD(leaf, static_cast<int>(payload - data));
    if (native && !split) {
      write_page_and_unlock(payload, address, sizeof(LeafEntry), cas,
                            lock_address, tag, ctx, slot, false);
    } else {
      dsm->write_sync(payload, address, sizeof(LeafEntry), ctx);
      if (native) unlock_addr(lock_address, tag, cas, ctx, slot, false);
      else release();
    }
    return;
  }
  throw std::runtime_error("Sherman key missing from protected leaf");
}
