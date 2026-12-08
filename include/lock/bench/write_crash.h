#pragma once

#include <cstdint>

namespace lock {

// Benchmark-only payload bit. Request IDs on these nodes never use bit 63.
inline constexpr uint64_t kCrashWriteTag = uint64_t{1} << 63;

// Shared with the victim's local supervisor. The child writes this before
// self-SIGKILL, and the supervisor reads it only after waitpid.
struct WriteCrashStamp {
    uint64_t request;
    uint64_t position;
    uint64_t before_post_ns;
    uint64_t before_kill_ns;
};
static_assert(sizeof(WriteCrashStamp) == 4 * sizeof(uint64_t));

} // namespace lock
