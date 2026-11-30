# lock

RDMA locking implementations and experiment runner. Three lock backends (CAS, replicated Mu, direct handoff), a shared workload driver and CloudLab deployment scripts.

## Local core build

    cmake -S . -B build -DLOCK_WITH_RDMA=OFF
    cmake --build build -j
    (cd build && ctest --output-on-failure)

Hardware tests require InfiniBand and libibverbs. See docs/architecture.md.

## CloudLab build toolchain

The project accepts **CMake 3.16.3** (the Ubuntu 20.04 system version). It still
requires a compiler and standard library implementing C++20; GCC 10 or newer is
recommended. If the system C++ compiler is too old, install `g++-10` and use
`CXX=g++-10 cmake -S . -B build` to configure a **fresh** build directory.

## DecLock and ShiftLock exclusive microbenchmark

`lock_exclusive_bench` runs exclusive acquire followed immediately by release.
It has a dedicated entry point and reuses the repository's InfiniBand RC
transport, TCP bootstrap, CQ polling, workload picker, and latency samples.
There is one process per node, one registered lock table on the memory node,
and one in-flight request per logical worker. The memory node runs the start
and stop barriers. The clients perform all timed lock operations.

### CloudLab

Build on each host with the same compiler and commit.

`bash
cmake -S . -B build -DLOCK_WITH_RDMA=ON -DCMAKE_BUILD_TYPE=Release
cmake --build build --target lock_exclusive_bench -j
`

Set `PEERS` to the same experiment-fabric addresses on each node. Set `ID` to
1 on the memory node and to that client's ID on each client. Start the
following on every host, then repeat with `--backend=shiftlock` and a fresh
process on every node. Select the local device with `--device` if needed.

`bash
PEERS=1@10.10.1.1,2@10.10.1.2,3@10.10.1.3
timeout 90s ./build/lock_exclusive_bench \
  --id="$ID" --peers="$PEERS" --memory-node=1 --backend=declock \
  --workers=1 --locks=1 --distribution=uniform --seconds=5 --seed=1
`

Run with one client and one worker for uncontended latency. Use multiple
client hosts with one lock for cross-node contention. Increase `--locks`
and use `uniform`, `zipf_0.5`, or `zipf_0.99` for a multi-lock workload.
Match the topology, worker count, seed, duration, CPU placement, and fabric
for both runs. The memory-node MR defaults to 128 MiB and can be enlarged with
`--memory-mib` on that host. DecLock's lock table size grows with the ring
capacity. `--latency-sample-capacity` can raise the per-client sample budget
when a trial fills it.

### Protocol and transport choices

| Path | DecLock CQL, exclusive | ShiftLock, standard CAS + RC |
| --- | --- | --- |
| Acquire an empty lock | One 64-bit FAA | One 64-bit CAS from zero to the caller's request ID |
| Release with no successor | One dequeue FAA and a speculative ring READ, posted together with a single CQE | One CAS from the caller's request ID to zero |
| Queue behind a holder | Publish one 8-byte ring entry with an inline WRITE, then wait for a grant | Retry the tail CAS with the returned old tail as the next expected value. After enqueue, send `Successor` and wait for `Handover`. |
| Transfer ownership | Send one grant. Refetch the first waiter slot if its ticket is stale or unpublished. | Send directly to a known successor. If a tail-clear CAS fails first, poll locally until its `Successor` arrives. |

- **DecLock.** The acquire FAA increments occupancy. The release FAA
  decrements occupancy and advances the head in the same word. The layout
  uses a 40-bit head and 24-bit occupancy, with a 40-bit ticket in each aligned
  ring entry. The ring capacity is rounded up to a power of two that can hold
  every configured worker on a single lock. An immediately granted caller
  skips publication. A delayed waiter can publish after the first prefetch,
  so the releaser checks the expected ticket before sending a grant. The
  release preserves CQL's speculative batch even for an empty queue, keeping
  one completion while exposing both verbs in the counters.
- **ShiftLock.** Each lock is one 8-byte tail. The CAS loop preserves the
  predecessor/successor order of successful tail updates using the CloudLab
  atomics available here. A failed CAS returns the next candidate directly,
  so the retry path needs no separate READ. A request ID ties early
  `Successor` and `Handover` messages to the correct worker and acquisition.
  This writer-only path omits reader epochs, `RelCnt`, recovery, and the
  extended atomic tail exchange. The benchmark reports enqueue retries
  separately from tail-clear misses.
- **Transport.** Both clients use the existing RC mesh and inline SEND path.
  That reuses preposted receives, periodic send completions, and the current
  bootstrap. The lock data plane uses no peer SEND on an uncontended
  acquisition or release. A peer handoff completes on the sender when its
  SEND is posted. The receiver enters only after consuming the grant.
  Same-host notifications go through the same handlers in memory and are
  counted separately. RC QP setup and barriers run outside timing. This
  fixed-topology benchmark assumes healthy peers, and an incomplete drain
  or a transport error fails the run.

The baselines follow the exclusive paths in the
[DecLock paper](https://arxiv.org/html/2505.17641v1),
[CQL implementation](https://github.com/dracit7/declock/blob/master/lock/dmlock/remote.cc),
[ShiftLock paper](https://www.usenix.org/system/files/fast25-gao.pdf), and
[ShiftLock MCS baseline](https://github.com/thustorage/shiftlock/blob/master/src/baselines/mcs.rs).

Each client's `RESULT` reports goodput in its fixed measurement window and
latencies for all submitted operations, including those drained afterward.
Sum `ops_per_sec` across clients. Keep the latency percentiles per client.
Memory-node verbs and peer notifications include the drained operations, so
divide their sums by the sum of `completed` for per-pair counts. The native
binary reports the ShiftLock variant as `shiftlock_rc_cas`. The deterministic
`exclusive_baselines` CTest exercises the uncontended verb counts, delayed
CQL publication with a stale slot, and early and late ShiftLock Successor
delivery.
