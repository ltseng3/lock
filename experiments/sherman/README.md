# Sherman backend comparison

This runner compares Sherman native batched unlock, native split write/unlock,
external CAS, Mu, fixed-deadline HaMu, and exclusive DecLock CQL. It fetches
pinned upstream Sherman and CityHash and builds them with the lock engines on
this branch. The Sherman patch uses standard verbs, host-memory lock words, and
one application thread per host.

## CloudLab

Use an InfiniBand allocation with 2–10 writer hosts and three lock hosts. The
commands below use the checked-in [Apt13 topology](../topologies/apt13.json).
For another allocation, use a topology JSON with its SSH endpoints and
InfiniBand addresses. Run on the node identified by controller_node_id.
The controller needs Git, rsync, Python 3, and Matplotlib. Writer hosts and
the first lock host need a C++20 compiler (GCC 10
or later), CMake, make, libibverbs development headers, Boost coroutine and
system, and libmemcached development headers. Remaining lock hosts need the
same compiler, CMake, make, and libibverbs development files. Install
memcached on the first lock host. On Ubuntu or Debian, add `--bootstrap`
to let the runner install the missing build and memcached packages on the
participating hosts. This requires root or noninteractive sudo. Install
Git, rsync, Python, and Matplotlib on the controller before running.
Pass `--bootstrap` when increasing the client count to include writers that
still need setup.

For manual setup on Ubuntu 20.04, install these on every build host:

    sudo apt-get install cmake make g++-10 libibverbs-dev

Install these on each writer and on the first replica when running DecLock:

    sudo apt-get install libmemcached-dev libboost-coroutine-dev libboost-system-dev

On the first replica, also install `memcached`.

The runner checks C++20 support on each build host before staging sources.
It tries the default compiler and then available versioned GCC compilers
and Clang. Use `--compiler g++-10` to select that compiler on every build
host. Each host's selection and version are archived.

The runner uses the repo's memlock helper. Writers need at least 3 GiB of
registered-memory allowance and corresponding RAM. It stages the sources and
builds fresh binaries in a unique temporary directory per invocation. Set
the device and InfiniBand port in the topology. The host-memory Sherman
fixture requires an InfiniBand LID. Keep the experiment clocks within the
configured HaMu bound of 1 ms. The default lease in this fixture is 50 ms
with a 5 ms check-to-completion work bound. A grant without enough time or an
observed overrun fails the trial.

The runner configures all build hosts before compiling any binaries. Use
`--build-jobs 2` to reduce compiler parallelism per host. The default timeout
is 1,200 seconds per host for each configure or build phase. Override it
with `--build-timeout`.

Print the plan without contacting CloudLab:

    python3 experiments/sherman/run_sherman.py --topology experiments/topologies/apt13.json --dry-run

On the controller, start with a base check:

    python3 -u experiments/sherman/run_sherman.py \
      --topology experiments/topologies/apt13.json \
      --backend native --backend declock --backend hamu \
      --workload hot --updates 10000 --repeats 1

The first two client IDs are selected as writers by default. Use
`--client-count N` to take the first N client IDs, or `--writers ID0 ID1 ...`
to select explicit IDs. Writer 0 joins first and hosts the preloaded tree
at every client count. The first lock host runs a fresh memcached process for each
trial and hosts the DecLock ring when selected. CAS uses the existing
three-host shard mapping. Mu and HaMu use three replicas and two lanes. DecLock
uses one lock host, successor prefetch, and read/atomic depth 4. There is one
update slot per writer by default. The trial measures healthy-path updates
of existing records and makes no structural changes while timing.

Use `--outstanding-per-client` to run up to 128 update slots per writer with
one coroutine progress loop per host. On Apt13, ten writers give a maximum
of 1,280 configured slots. Both the leaf write and lock release must finish
before a slot is reused. First validate a lower-concurrency run, then vary
only this setting to compare offered concurrency:

    python3 -u experiments/sherman/run_sherman.py \
      --topology experiments/topologies/apt13.json --client-count 10 \
      --bootstrap --build-jobs 2 \
      --outstanding-per-client 16 --backend native --backend declock --backend hamu \
      --workload zipf --repeats 1

For a HaMu and DecLock cohort sweep at the same load:

    python3 -u experiments/sherman/run_sherman.py \
      --topology experiments/topologies/apt13.json --client-count 10 \
      --build-jobs 2 --outstanding-per-client 32 \
      --backend declock --backend hamu --workload uniform --workload zipf \
      --cohort-cap 0 --cohort-cap 1 --cohort-cap 4 --cohort-cap 16 --repeats 3

Cap 0 bypasses the shared application-level cohort queue. Cap 1 queues
same-host writers per leaf and serves one update per remote grant. Caps above
1 let waiting local writers reuse the grant for serial updates of that leaf.
The cap includes the first update. A cohort releases early when its local queue
empties or, for HaMu, when the current lease lacks time for another update.
The sweep builds once and records the number of locally borrowed updates in
`summary.csv`, with a separate workload plot for each cap.

## Throughput and latency sweep

On the Apt13 controller, run:

    python3 -u experiments/sherman/run_sherman.py \
      --topology experiments/topologies/apt13.json --build-jobs 2 --latency-sweep

This builds once and schedules 108 trials per repeat. It uses 5 and 10 client
hosts, 10, 40, 80, 160, 320, and 500 outstanding operations cluster-wide, and
100%, 50%, and 5% updates. Each host completes 40,000 operations against
10,000 preloaded keys chosen with Zipf 0.99. Searches use Sherman's lock-free
search path. Updates use Sherman native, HaMu with cap 16, or DecLock with
cap 16. Tree data QPs and the HaMu client-to-leader and DecLock client-to-memory
links use read/atomic depth 4. The three backends use the same seeded keys,
mixes, and lock-stripe mapping. The default is one repeat.

Add `--sweep-load 40` for an 18-trial check. Repeat the flag to choose several
loads. The archive includes `throughput-vs-latency.png`,
`throughput-vs-latency.pdf`, operation-tagged latency samples, and
`summary.csv`. Each point uses throughput over all completed searches and
updates and the maximum p99 across writer hosts. With multiple repeats the
plot uses medians of each trial metric. To regenerate the plot from the
archive, pass its extracted directory to `plot_latency_sweep.py`.
Each latency sweep also generates a compact two-row paper figure in PDF and
300-dpi PNG for each rank order present (`sherman-sequential-paper` or
`sherman-shuffled-paper`). The archive includes both plotters.
To regenerate the paper figure from the extracted archive, run:

    python3 extracted-run/plot_sherman_paper.py extracted-run

To change only how popularity maps onto the existing tree, compare sequential
and shuffled Zipf ranks at selected update-only loads:

    python3 -u experiments/sherman/run_sherman.py \
      --topology experiments/topologies/apt13.json --build-jobs 2 \
      --latency-sweep --sweep-update-percent 100 \
      --zipf-rank-order sequential --zipf-rank-order shuffled \
      --sweep-load 40 --sweep-load 320 --sweep-load 500 --repeats 3

Shuffling uses one fixed permutation of the preloaded keys for all hosts,
backends, loads, and repeats. The tree layout, operation mix, and sampled ranks
stay fixed between the two settings. The archive contains plots with shared
axes and the fraction of updates targeting the busiest leaf in
`summary.csv` as `hottest_leaf_update_share`.

To run the original workload bar-chart campaign:

    python3 -u experiments/sherman/run_sherman.py \
      --topology experiments/topologies/apt13.json

This gives 54 trials, with 100,000 updates per writer, the same seeded streams
per backend, and three rotated repeats. The hot workload skips lookup. Both
37-leaf workloads include root lookup in each timed sample. Each writer checks
every key against exact expected counts. The controller checks the layout,
counts, final values, and sample counts before adding a row to summary.csv.
The first available ports start at 28725; set --first-port for another
unused range on the allocation.

The runner prints a DOWNLOAD command for the tarball. The archive includes
topology, source revisions, remote build logs with binary hashes, per-trial
settings, writer samples and logs, summary.csv, and performance-by-workload.png
when plotting succeeds. Failed campaigns still bundle the available logs.
To regenerate the figure after extraction, run:

    python3 /path/to/extracted-run/plot_sherman.py /path/to/extracted-run

The plot pools all writers' latencies within each trial. Throughput divides
the combined update count by the longest writer interval. Bars and whiskers
show the trial median and observed min–max.
