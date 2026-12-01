# RDMA locks

This repository contains a shared RDMA transport, three lock backends, and a
workload runner. Clients and replicas establish reliable connected (RC) queue
pairs at startup. Clients then use SEND, WRITE, READ, or CAS according to the
backend. The same client driver supplies key distributions, concurrency, and
critical-section work to all backends.

## Backends

| Backend | Acquire | Release |
|---|---|---|
| CAS | RDMA compare-and-swap on the key's owner | RDMA WRITE or guarded CAS |
| Mu | The leader replicates the acquisition and grants ownership in per-key order | The leader replicates the release and advances the queue |
| Handoff | The leader replicates the acquisition and assigns its immediate predecessor | The client records release with RDMA WRITE and can pass ownership directly to its successor |

Mu and Handoff use a compact, append-only replicated log. In the ordinary
multi-lane configuration, each key maps to one lane. A lane owns its log
range, replication queues, and lock state. Independent keys can use different
lanes while all operations on a given key share one order. Handoff also has
a fixed-deadline mode with three replicas and independent replication lanes.

## Fixed-deadline Handoff

### Acquiring and releasing a lock

1. The client submits an acquisition with a fresh request ID and an absolute
   deadline rounded down to a microsecond. The leader serializes a 12-byte
   record: the existing 8-byte command followed by a 4-byte microsecond
   offset from the shared trial epoch. Release markers and frontiers stay
   8-byte aligned. The runner supplies the same epoch to all participants,
   including the replacement. Direct launches require
   `--handoff-epoch-us` with that same value on every node.
   The epoch allows about 71 minutes of deadlines. Issuance stops before
   an offset could wrap. The packed layout uses 20 bytes per slot including
   the release marker, down from 24 bytes.
2. The leader writes a batch of records to each follower before publishing
   its end index with an ordered, signaled WRITE on the same queue pair.
   The leader counts its own copy and advances the committed prefix when a
   follower's frontier completion establishes a majority. The lane can
   coalesce up to twice the configured replication batch, at most 32
   acquisitions across three inline payload WRITEs and one frontier WRITE.
   A 128-byte inline WRITE fits ten complete records. A WRITE may end within
   a record because recovery reads only through the ordered frontier. For a
   partial group, the polling loop aims to wait at most 2 µs after noticing
   the first ready request. It publishes earlier if the group fills or
   publishing it would use the remaining commit-window slots.
3. The leader sends `ORDER` to the requesting client and, in the push path,
   `NEXT` to its immediate predecessor on that key. `ORDER` establishes the
   predecessor. If one exists, the client waits for a matching `HANDOFF` or
   leader `GRANT` before starting. It starts at most once and first checks
   `now + clock_error + work_bound < deadline`. A request known locally to
   have skipped execution can retry at the tail with a fresh ID.
4. After protected work drains, the client can send `HANDOFF` to the next
   owner. It publishes a separate release marker containing the exact
   request ID for the log slot. Each follower has a bounded,
   best-effort marker queue. The current leader's marker queue controls
   client backpressure and shutdown draining. Batching reduces posting
   calls and completion entries without waiting for a batch to fill.
   The optional `fixed_handoff.release_markers: "leader"` sends client
   markers only to the current leader. The replacement then resolves
   missing markers by deadline, which can increase the takeover wait.

The leader advances each key's resolved prefix as matching markers arrive.
After `now - clock_error >= deadline`, it may create a marker for an expired
request. It sends a fallback grant only after all earlier acquisitions on the
key have resolved. The push policy gives a direct handoff a short grace period.

Two optional fixed-deadline settings can be enabled independently in
`fixed_handoff`.

- `"retirement_helper": true` runs one scanner per lane. It watches the
  active head's marker and the next expiry or fallback time on a 32 µs
  cadence, and sends hints to the lane owner. The lane owner rechecks current
  state before retiring requests or issuing grants. It still checks the
  affected lock inline before every commit. The helper uses another
  busy-polling thread per lane.
- `"batch_release_acks": true` sends up to five exact request IDs per
  client and lane in one message. Full batches are sent promptly, and
  partial batches are eligible to send after 16 µs. A request's
  `NEXT` stays ahead of its ACK on the same queue pair. The ACKs reclaim
  client continuation state. Recovery still uses release markers and
  deadlines.

To compare with the old publication cadence, set
`"frontier_coalescing": false` within the suite's `fixed_handoff` object
or pass `--handoff-frontier-coalescing=0` to each replica on direct launches.
This flushes each configured batch immediately. To restore the old 16-byte
format, revert `Coalesce fixed Handoff publications behind one frontier`
before `Pack fixed-deadline Handoff records into 12 bytes`. Start a fresh
run with the same build on every participant after changing the format.

### Failure handling

- **Client crash.** Other clients can publish their releases normally. The
  leader resolves the crashed client's missing markers by deadline and can
  grant the next eligible request.
- **Follower stall or crash.** An RDMA failure can remove a follower from
  publication. A lane can also fence its queue pair to a stalled follower
  after its batch credits stay full for 50 ms without progress and the other
  live follower has published the full posted prefix on that lane. New commits
  still require the leader and a live follower. A lane does not reuse a fenced
  queue pair during that tenure. The leader stops service on quorum loss.
- **Leader crash.** The controller confirms the old process has exited and
  signals the two survivors. They close its replication queue pairs. The
  replacement repairs each lane's published prefix, merges exact-ID release
  markers, and resolves missing markers by deadline. It opens service after
  all old lanes have resolved. Clients switch after receiving a
  `RecoveryReady` boundary for every lane.

This mode assumes crash-stop processes, one leader promotion, a shared
physical clock epoch, a known clock-error bound, and ordered, CPU-visible
RDMA publication. The work bound covers scheduling and all outstanding
effects, including effects already issued when a client crashes. The
benchmark's protected WRITE targets the final replica in the topology.
That replica must stay available for trials with a protected WRITE. Log
slots are append-only, and runs must fit the registered log space.

## Code reading roadmap

| Step | Files | What to follow |
|---:|---|---|
| 1 | [Wire types](include/lock/types.h), [client entry point](src/client_main.cc), [server entry point](src/server_main.cc) | How the topology, backend, options, and wire messages connect |
| 2 | [Client engine](src/bench/client.cc), [workload selection](src/bench/workload.cc) | One operation from key selection through authorization, protected work, release, and benchmark completion |
| 3 | [Mu state](src/locks/mu_state.cc), [Mu runtime](src/locks/mu_leader_runtime.cc), [Handoff state](src/locks/handoff_state.cc), [Handoff runtime](src/locks/handoff_leader_runtime.cc) | Where per-key order is decided and how replication and communication workers exchange requests and responses |
| 4 | [Compact log](src/locks/mu_compact_log.cc), [replication progress](include/lock/locks/replication_progress.h), [Handoff layout](include/lock/locks/handoff_layout.h), [lane layout](include/lock/locks/lane_layout.h) | How records, release markers, and completion credits map to memory and quorum progress |
| 5 | [Deadline checks](include/lock/locks/handoff_deadline.h), [client recovery](src/bench/handoff_client_recovery.cc), [leader recovery](src/locks/handoff_recovery.cc) | Clock guards, follower marker backpressure, prefix repair, and the barrier before replacement service |
| 6 | [RDMA transport](src/rdma/transport.cc), [smoke test](src/rdma/smoke_main.cc) | Queue-pair bootstrap, inline writes, completion polling, and transport failures |
| 7 | [Cluster runner](experiments/run.py), [fault controller](experiments/recovery_control.py), [plotter](experiments/plot_recovery.py) | Deployment, fault injection, per-trial artifacts, and recovery plots |

The hardware-free [client tests](tests/unit/peer_read_client_test.cc),
[leader tests](tests/unit/leader_batch_test.cc), and
[takeover tests](tests/unit/fixed_handoff_recovery_test.cc) exercise message
ordering, release-marker backpressure, quorum progress, and prefix repair.

## Build and test

Use CMake 3.16 or newer and a C++20 compiler. GCC 10 or newer is recommended.
Build the hardware-free tests without an RDMA device:

```bash
cmake -S . -B build -DLOCK_WITH_RDMA=OFF
cmake --build build -j
(cd build && ctest --output-on-failure)
python3 -m unittest discover -s tests/python
```

CloudLab runs require active InfiniBand. On Ubuntu or Debian, the runner
checks dependencies on every node before deployment and installs missing
packages with `apt-get`. That includes rsync, Python 3, CMake, a toolchain
with the required C++20 features, and the InfiniBand verbs libraries.
Installation needs package repository access and either root or
noninteractive sudo. Run from the controller named in the topology file
with Python 3.8 or later and SSH access to the other nodes.

```bash
python3 -u experiments/run.py --topology experiments/topologies/apt8.json --smoke
```

The recovery and resource campaigns also install Matplotlib and NumPy on
the controller if needed. Run setup on newly allocated nodes even when
they reuse the previous topology IPs.

A targeted follower-crash sweep runs three workloads with three repetitions
each, after one deploy, build, and smoke test. With completion traces on, the
runner requires each surviving client to finish work in the 500–1,000 ms
window after the injected SIGKILL. The runner preserves the per-client counts
and logs even if the check fails.

```bash
python3 -u experiments/handoff_bottlenecks.py --campaign recovery \
    --recovery-scenario follower --topology experiments/topologies/apt8.json
```

The recovery campaign with the scenario filter removed also runs no-fault
controls, client and leader crashes, combined failures, and parameter
sweeps. Use `--campaign peak` for the Mu and Handoff throughput matrix or
`--campaign bottlenecks` to compare batching and replication settings.
`--repetitions 1` gives a shorter run for any campaign.

### Fixed-deadline lane scaling

```bash
python3 -u experiments/handoff_bottlenecks.py --campaign fixed-lanes \
    --repetitions 1 --topology experiments/topologies/apt8.json
python3 -u experiments/handoff_bottlenecks.py --campaign recovery \
    --recovery-lanes 4 --recovery-scenario leader --repetitions 1 \
    --skip-setup --topology experiments/topologies/apt8.json
```

The scaling sweep uses one, two, and four lanes. It holds total outstanding
requests at 320 in one series and raises them to 320, 640, and 1,280 in the
other on the five-client topology. The same clients offer more concurrent
work in the second series. Keys are assigned to lanes, so Zipf traffic can
still concentrate on one lane. `replication-batches.csv` reports entries per
publication from the profiled runs. The sweep uses a 1 GiB memory region per
replica to leave room for the append-only log. For a follower-crash check,
run the same recovery command with `--recovery-scenario follower`.

On the 13-node topology, use `--campaign lane-compare --compare-clients 5`
or `--compare-clients 10` to run a matched comparison on the same replicas.
Both groups sweep 80, 320, 640, and 1,280 outstanding requests with uniform
and Zipf 0.99 workloads. They compare legacy push, fixed-deadline push, and
fixed-deadline push with leader-only release markers at two and four lanes.
The sweep also tries legacy retirement GC with its 512-entry window and a
configured batch of eight records for leader-only markers at four lanes
(up to 16 records per frontier with coalescing).
Goodput and p99 plots use the uninstrumented trials. Separate four-lane
diagnostic trials at 640 outstanding collect CPU, network, and batch data.
Use `--recovery-release-markers leader` with the recovery campaign to
measure the failover tradeoff.

The short retirement comparison runs the baseline, scanner only, ACK
batching only, and both at four lanes with leader-only markers. It defaults
to the first five clients in the topology and sweeps two uniform loads and
one Zipf load. Use one repetition for 12 trials.

```bash
python3 -u experiments/handoff_bottlenecks.py --campaign retirement-quick \
    --topology experiments/topologies/apt13.json --repetitions 1
```

### Exclusive fast-path comparison

```bash
python3 -u experiments/handoff_bottlenecks.py --campaign exclusive-quick \
    --topology experiments/topologies/apt13.json --repetitions 1
```

This uses the first five clients, 1,000 locks, an empty critical section,
four logical workers per client, one warmup second, and four measurement
seconds per trial. All three implementations use the same key generator and
seed derivation and count only pairs that start and finish within the window.
The uniform loads are 20, 80, 320, and 640 outstanding requests. The
Zipf 0.99 loads are 20 and 80.

Fixed-deadline Handoff uses four lanes, leader-only release markers, frontier
coalescing, and batched release ACKs. Its three replicas run on the allocated
server nodes. DecLock and ShiftLock also use all three replica hosts by
default. Lock ID `k` lives on replica index `k % 3` at local index `k / 3`
(integer division). Each client uses one RC QP per memory node. All one-sided
operations on a lock table go to the lock's home. The first replica coordinates startup
and shutdown. Its peers host their shards until all clients have drained.

DecLock uses the exclusive CQL path with a ring sized for the trial's
outstanding requests. ShiftLock uses standard CAS and RC peer handoff with
an exclusive tail queue. A hot lock still uses one memory node, so
sharding spreads independent lock traffic and leaves contention on that
lock intact. Client results record the ordered `memory_nodes` list and
`completed_by_shard` in the same order. These counts sum to each client's
measured completed pairs.

For a single-server A/B run, add `--exclusive-memory-shards 1` to the
campaign command. Individual suites can set `"memory_shards": 1` or
`"memory_shards": 3`. For direct launches, pass the same ordered
`--memory-nodes=1,2,3` on each node. The existing `--memory-node=1`
syntax selects a single server.

#### Local lock cohorts

Add `--local-cohort-max 4` to the `exclusive-quick` command, or set
`"local_cohort_max": 4` in an experiment suite. The standalone binary
also accepts `--local-cohort-max=4`. Both lock backends use the same
per-client-host FIFO policy. The default is 1, which keeps one remote
acquire/release pair per operation and bypasses the local queue.

With a cap of 4, one request acquires the remote lock and retains its
ticket or tail token while up to three queued same-host requests execute
their empty critical sections in FIFO order. The representative then
releases the remote lock through CQL or ShiftLock. Any remaining local
waiter must acquire the remote lock again. This bounds reuse of each
remote acquisition. DecLock's timestamp-based ordering across hosts is
outside this mode.

Each local request contributes one completed pair and one latency sample
inside the usual measurement window. The representative completes at
the usual remote release boundary. Results report `local_pairs` inside
the measurement window and `local_pairs_total` including warmup and drain.
For an A/B comparison, hold sharding, workload and RDMA settings fixed
and compare caps of 1 and 4.

#### DecLock local reader sharing

Set `"local_read_percent"` to an integer from 0 to 100 in a DecLock-only
suite with `"critical_section_ops": 1`. A direct launch uses
`--backend=declock --local-read-percent=95 --local-cohort-max=4`. The
percentage is the probability of drawing a reader for each request.
Every request issues one signaled 8-byte READ or inline WRITE to the
same protected value for that lock, on the lock's memory shard. The
lock-only workloads above keep their empty critical sections when
`local_read_percent` is omitted.

Each client host has a FIFO per lock. The request at its head takes
**exclusive** remote CQL ownership. A writer uses it alone. A reader
seals a batch at the remote grant and also admits the consecutive
readers at the front of the local FIFO, up to the cohort cap including
the representative. The batch stops at the first writer. Later arrivals
wait for a new CQL acquisition. Readers in a batch can have their data
operations posted at the same time. Per-QP read/atomic depth limits how
many can be in flight on the NIC.

The host releases CQL only after every admitted data operation has
completed. A writer behind the batch takes a fresh remote lock before
posting its write. Readers on different hosts serialize through the
same exclusive CQL queue. This mode uses healthy clients and memory
nodes throughout the trial.

A follower's pair completes at its data CQE. The representative's pair
completes at the existing CQL release boundary. Goodput counts each pair
once, inside the same measurement window. `local_pairs` counts measured
follower reads that reused a remote grant. `protected_reads` and
`protected_writes` include warmup and drain and are separate from the
lock-protocol verb counters. Cap 1 is the A/B control with the same
read/write workload and one remote acquisition per request.

For a short CloudLab run with five clients, three memory shards, and
80 outstanding requests:

`bash
mkdir -p results/local-read-sharing
PYTHONPATH=experiments python3 - <<'PY'
import json
from pathlib import Path
from handoff_bottlenecks import exclusive_quick_suites, write_client_subset

out = Path("results/local-read-sharing")
write_client_subset(out / "topology.json", Path("experiments/topologies/apt13.json"), 5)
base = dict(exclusive_quick_suites(1, 5))["declock-cql-3mn-zipf_0.99"]
suite = dict(base, name="declock-local-read-sharing", outstanding=[4],
             local_read_percent=95, local_cohort_max=4, critical_section_ops=1)
(out / "suite.json").write_text(json.dumps(suite) + "\n")
PY
python3 -u experiments/run.py --topology results/local-read-sharing/topology.json \
    --suite results/local-read-sharing/suite.json
`

The bundle includes goodput and worst-client acquisition p99 plots,
per-trial CSVs, manifests with active nodes, and raw logs. The baseline
client logs also include memory-node verbs and peer notifications, whose
counters cover warmup and drain as well as the measurement.

The final `UPLOAD` line gives the archive path. Recovery archives contain
plots, a trial CSV, manifests, and node and supervisor logs. Throughput plots
use 10 ms bins aligned approximately across hosts. Promotion gaps use each
client's monotonic clock. To regenerate plots, pass the trial directories
that contain `suite.json` to `experiments/plot_recovery.py`:

#### Tuning the exclusive baselines

| Suite key | Default | A/B settings |
| --- | --- | --- |
| `cql_prefetch` | `"successor"` | `"ring"` restores the full-ring release read. |
| `shift_retry_base_ns` | `1000` | `0` restores immediate CAS retries. Try `500`, `1000`, and `2000`. |
| `read_atomic_depth` | `1` | Try `4` and `8` with the same settings on the memory node and every client. |

Set these keys in the JSON passed to `experiments/run.py --suite`. The
standalone `lock_exclusive_bench` accepts the corresponding flags
`--cql-prefetch`, `--shift-retry-base-ns`, and `--read-atomic-depth`.
Depth changes apply to memory-node links. The process checks the NIC's
per-QP initiator and responder limits and fails at setup if the requested
setting is unsupported or the peers disagree.

- **DecLock** records its ticket on every acquire. An exclusive holder
  therefore knows the successor's slot before it releases. The client posts
  the dequeue FAA and one 8-byte speculative READ together, with one CQE.
  When the FAA returns an empty queue after dequeue, the client ignores the
  read. Otherwise it checks the ticket and refetches the slot if publication
  raced with the read. The ring still holds the maximum configured queue.
- **ShiftLock** issues the first CAS immediately. After a failed enqueue
  CAS, it schedules its retry with the tail returned by that CAS and a
  random delay between half and all of the backoff window. The window
  doubles on successive failures and caps at 16 times the base. CQ polling
  and other requests continue while retries wait. The two-CAS uncontended
  pair and direct RC handoff use the same operations as before.

For a matched comparison, hold the topology, workload seeds, and measurement
window constant and vary one setting at a time. Start with depth one.
For DecLock, compare ring and successor reads at high uniform load. For
ShiftLock, compare retry settings under Zipf and sweep depth under uniform.
Report completed pairs per second, worst-client acquire p99, `mn_read_bytes`,
and `cas_enqueue_retries`. The verb counters include warmup and drain,
so divide by `total_completed` for per-pair values.


```bash
python3 experiments/plot_recovery.py --output plots results/RUN_DIRECTORY
```

## CPU, network, and diagnostics overhead

On the CloudLab controller, run a short check before collecting the full resource sweep.

```bash
python3 -u experiments/handoff_bottlenecks.py --campaign resources \
    --resource-quick --repetitions 1 --topology experiments/topologies/apt8.json
```

The quick sweep runs six trials at 80 and 640 total outstanding requests.
Remove `--resource-quick --repetitions 1` for the full sweep with three
repetitions. It uses uniform and Zipf 0.99 workloads at 80, 320, and 640
outstanding requests. It compares one-lane Mu, push Handoff, Handoff with
peer READ and GC, and fixed-deadline Handoff, plus four-lane Mu and Handoff
with peer READ and GC. Each seed runs in three modes with rotated order.

| Mode | What runs |
|---|---|
| `off` | Benchmark alone |
| `poll` | An external sampler on each node reads Linux process and thread CPU time and RDMA port counters once per second |
| `profile` | The benchmark's existing `--profile-leader` counters and periodic log output |

The sampler keeps snapshots in memory and flushes after the trial. It uses
the common client measurement window with a 100 ms margin at each boundary,
so host clocks need to agree within that margin. If more than one InfiniBand
device is active on the configured port, set `device` in the topology. Port
counters include all traffic on that port. `--resource-cpu` can pin the
sampler to a CPU ID reserved for it on every node. Leave it unset if none
is reserved. `--resource-poll-ms` changes the sampling period.

The archive printed on the `UPLOAD` line includes raw snapshots and logs,
goodput–latency and leader utilization plots, and `diagnostics-overhead.csv`
with paired goodput and worst-client acquisition p99 changes against `off`.
`node-resources.csv` and `thread-resources.csv` contain CPU, TX/RX rate,
and packet-rate details. `resource-errors.csv` lists missing or invalid counter
windows. A busy-polling worker can use a full core at low load. Read the
resource graphs alongside the goodput and p99 curves.
