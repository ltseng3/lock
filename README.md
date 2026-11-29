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

## Fixed-deadline Handoff developer guide

The fixed-deadline Handoff mode implements the push protocol and Algorithm 4
from the MuLock v0.5 reference. Its recovery configuration uses three replicas,
one replication lane, a single controller-triggered promotion, and crash-stop
clients. The replica order in the topology names the original leader,
replacement, and witness. The benchmark's optional protected WRITE targets the
witness, which stays online in the leader and client crash suites.

### Protocol and code

- **Acquire and authorize.** The client assigns a fresh request ID and an
  absolute deadline at submission. Mu exposes the record after a quorum
  completes replication. The leader sends `ORDER` and, for a contended push
  acquisition, sends `NEXT` to its immediate predecessor on that key. A
  predecessor-free `ORDER`, a matching `HANDOFF`, or a matching leader `GRANT`
  after `ORDER` authorizes the client once. See
  [handoff_state.cc](src/locks/handoff_state.cc) and
  [client.cc](src/bench/client.cc).
- **Drain and release.** The client checks `now + clock_error + work_bound < E`
  before it issues any protected effects. After the work drains or is skipped,
  a valid `NEXT` lets it send `HANDOFF` independently of marker-write credits.
  It queues an exact-ID marker WRITE to each replica with independent credits.
  Only requests known locally to have skipped work can retry at the tail with
  a fresh ID. See [handoff_client_recovery.cc](src/bench/handoff_client_recovery.cc).
- **Client failure.** A leader may synthesize a release marker when
  `now - clock_error >= E`. Transport failure can stop attempts to use a QP.
  The deadline or a valid marker supplies the evidence that protected effects
  have permanently ceased. The leader advances the resolved prefix per key and
  can grant the next live request once every earlier acquisition for that key
  has resolved. The push path defaults to a 100 µs grace before this fallback
  grant. The leader-mediated policy sends the grant as soon as the prefix resolves.
- **Replicate.** The fixed layout keeps a packed request and deadline together
  in a 16-byte record, an aligned 8-byte release word per slot, and an aligned
  publication frontier. Each RC QP writes the records before publishing its
  frontier. The frontier completion advances the leader's quorum progress.
  See [handoff_layout.h](include/lock/locks/handoff_layout.h) and
  [mu_compact_log.cc](src/locks/mu_compact_log.cc).
- **Recover.** After the supervisor confirms that the original leader has
  exited, both survivors fence its replication QPs. The replacement repairs
  the longer published prefix onto the shorter survivor and merges exact-ID
  markers from both. All recovered requests must resolve by release evidence
  or their committed deadlines before the replacement admits work. It then
  resumes the normal leader runtime at the end of the recovered log.
  See [handoff_recovery.cc](src/locks/handoff_recovery.cc).

The testbed supplies a shared physical clock epoch, the configured maximum
clock error on every participant, ordered RC publication with CPU/DMA-visible
aligned marker and frontier words, and a hard work bound covering scheduling
and outstanding effects even after a client crash. The prototype uses
`system_clock` for deadline checks and `steady_clock` for measuring intervals.
For the empty-section test, the deadline contract still covers scheduling
between the check and the end of the protected section. The CloudLab suites
contain illustrative timing values. Set them to bounds justified for your
testbed before using the results to support a recovery claim. Keep the witness
online for suites that issue a protected data WRITE. Log slots are append-only
for the lifetime of a trial, and the trial must fit in the registered log area.

### CloudLab smoke and recovery trials

Use the experiment controller host in your topology. The first command tests
the links and builds the branch on all hosts. The remaining commands reuse
that deployment and write separate trial manifests. The runner prints per-node
`DEPLOY` and `BUILD` progress before `PLAN`. The smoke executable checks
RDMA connectivity without using any lease timing settings.

```bash
cd ~/lock
git fetch origin codex/handoff-fixed-deadline
git switch --track origin/codex/handoff-fixed-deadline

python3 experiments/run.py --topology experiments/topologies/apt8.json --smoke

for mode in push leader-mediated client-crash leader-crash combined; do
    python3 experiments/run.py \
        --topology experiments/topologies/apt8.json \
        --suite "experiments/suites/fixed-handoff-${mode}.json" \
        --skip-deploy --skip-build --show-clients || break
done
```

Use `--critical-section-ops 0` for an empty-section run, or keep the default
single 8-byte WRITE. The fault timestamps are offsets from each victim's
service-start marker. Inspect supervisor logs and `injection` in the manifest
to confirm both faults ran in the combined trial. Choose offsets farther apart
if testing a specific ordering. The runner checks for a completed barrier and
successful post-promotion work in leader-crash trials. Each manifest includes
surviving clients' throughput and latency, expired requests, leader grants,
and the replacement's prefix recovery and barrier times. `completed` counts
successful operations. A killed client's results are absent from the aggregate.

To locate the latest manifest for each configuration after a run:

```bash
python3 - <<'PY'
import json
from pathlib import Path

seen = set()
for suite in sorted(Path("results").glob("*/suite.json"),
                    key=lambda p: p.stat().st_mtime, reverse=True):
    name = json.loads(suite.read_text()).get("name", "")
    if name.startswith("fixed-handoff-") and name not in seen:
        seen.add(name)
        print(name, *sorted(suite.parent.rglob("manifest.json")), sep="\n  ")
PY
```

### CloudLab bottleneck sweep

Run this on the controller to build and smoke-test once, run the sweep, and
package the run directories and console logs. Upload the archive printed by
the final `UPLOAD` line. It also contains the available results from any
suite that failed.

```bash
python3 -u experiments/handoff_bottlenecks.py --topology experiments/topologies/apt8.json
```

The sweep matches the prior report's 1,000-lock workload, 80 and 320 outstanding
requests across five clients, uniform and Zipf 0.99 distributions, empty
critical sections, and three repetitions. It uses shorter trials to limit
append-only log growth. `report-legacy` uses the report's 512-entry replication
window and batch of 16. `matched-legacy` uses the fixed-deadline path's window
of 256 and batch of eight. The fixed suite compares release-marker batches of
one and up to 16, with no delay to wait for a full batch. Separate tests vary
the replication window or replication batch, test one hot lock with and
without a protected WRITE, and compare 2 s and 5 s crash histories.

Client results include per-replica marker WRs, posting calls, CQEs and peak
pending markers. The recovery result includes the marker merge, quiescence
wait and marker copy times. The client interruption is measured on each
client's local monotonic clock from its last completion under the old leader
to its first under the replacement. The manifest includes both leaders'
profiles for crash trials.


### Optimized Mu and Handoff sweep

Run this on the CloudLab controller to find the best measured settings for
each backend and compare them at matching lane counts.

```bash
python3 -u experiments/handoff_bottlenecks.py --campaign peak \
    --topology experiments/topologies/apt8.json
```

The default is 216 trials plus smoke. Use `--repetitions 1` for a shorter
screening run. Upload the archive on the final `UPLOAD` line.

The steady-state sweep holds topology and work constant at 1,000 locks,
uniform or Zipf 0.99 access, and 80, 320, or 640 total outstanding requests
with empty critical sections. It compares optimized Mu, direct push Handoff,
and Handoff with both peer READ and retirement GC at one, two, and four lanes.
The four-lane tests at 320 outstanding also toggle peer READ and retirement
GC individually. Fixed-deadline Handoff stays on one lane and uses release
marker batches of up to 16. It compares eight and sixteen acquisitions per
log publication, then tests leader failover with batches of up to sixteen.
The one-lane results measure backend differences at equal lane counts.
The multi-lane results measure scaling across keys with more leader workers.

A full 16-acquisition publication uses two 128-byte inline payload WRITEs
followed by one signaled frontier WRITE on each follower's RC QP. Takeover
continues to recover records only through the published frontier.

### Recovery stress sweep

Install Matplotlib on the CloudLab controller if needed, then run the
campaign. It performs one deploy, build, and smoke test before the sweep. The
final `UPLOAD` line names a tar archive with plots, trial CSV, suite settings,
manifests, and node and supervisor logs. Failed trials stay in the archive.

```bash
python3 -c 'import matplotlib' || python3 -m pip install --user matplotlib
python3 -u experiments/handoff_bottlenecks.py --campaign recovery \\
    --topology experiments/topologies/apt8.json
```

The default is 99 trials plus smoke. Pass `--repetitions 1` for 33 trials.
The main matrix covers uniform and Zipf access over 1,000 empty-section
locks and one hot lock with a protected WRITE. It runs no-fault controls,
client-only, follower-only, leader-only, client then leader, leader then
client, and closely spaced leader and client crashes. The follower test
kills the designated standby. The witness remains available for the
protected WRITE. Combined tests inject independent crashes with configured
offsets. The archive records both actual SIGKILL timestamps, so the observed
order can be checked.

The Zipf parameter sweeps vary lease length (10, 50, 150 ms), leader crash
time (1.5, 2, 5 s), offered load (80, 320, 640), and replication publication
batch (8, 16). The clock-error and work bounds are held fixed at the testbed
assumptions from the base suite.

- Throughput plots show 10 ms completion buckets averaged over the surviving
  clients before and after failure. They use real-time anchors to align
  hosts approximately. The per-client promotion gap uses a local monotonic
  clock.
- The history plot shows prefix recovery, marker merge and copy, quiescence,
  server recovery time, and the worst-client promotion gap by recovered entries.
- The parameter plot shows median throughput and worst-client acquisition p99
  with the observed trial range, plus per-trial leader recovery and client
  interruption times. The trials CSV includes pre- and post-fault rates
  using fixed windows and the actual injection timestamps.

The plotter can be rerun with `python3 experiments/plot_recovery.py --output plots
results/<run-directory> ...`. Pass the directories containing `suite.json`.
