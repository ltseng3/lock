#!/usr/bin/env python3
"""Stage, run, validate, and archive the Sherman lock comparison on CloudLab."""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import csv
import hashlib
import json
import math
from pathlib import Path
import shlex
import shutil
import socket
import subprocess
import sys
import tarfile
from tempfile import TemporaryDirectory, mkdtemp
import time
from typing import NamedTuple, Optional

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(HERE.parent))
from cluster import Remote, Topology
from run import kill_node, launch_process

SHERMAN_REV = "9bca43141f487f7a1b0492b88f106476eb3dbbf6"
CITYHASH_REV = "f5dc54147fcce12cefd16548c8e760d68ac04226"
BACKENDS = ("native", "native-split", "cas", "mu", "hamu", "declock")
WORKLOADS = ("hot", "uniform", "zipf")
NATIVE = {"native", "native-split"}
COHORT_BACKENDS = {"hamu", "declock"}
MAX_WRITERS = 10  # MAX_MACHINE in the Sherman patch.
MAX_OUTSTANDING = 128  # kMaxCoro in the Sherman patch.
MAX_COHORT_CAP = 16  # max_cohort_cap in local_cohorts.h.
SWEEP_CLIENTS = (5, 10)
SWEEP_LOADS = (10, 40, 80, 160, 320, 500)
SWEEP_MIXES = (100, 50, 5)
SWEEP_BACKENDS = ("native", "hamu", "declock")
ZIPF_RANK_ORDERS = ("sequential", "shuffled")
ZIPF_PERMUTATION_SEED = 0x5C5A83  # zipf_permutation_seed in trial.cc.
SWEEP_KEYS = 10_000
SWEEP_LOCKS = 1024


class Case(NamedTuple):
    backend: str
    workload: str
    cohort_cap: int
    repeat: int
    cache_port: int
    lock_port: int
    writers: tuple
    outstanding: int
    update_percent: Optional[int] = None
    zipf_rank_order: Optional[str] = None


def write_json(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")


def checked_out(root, url, revision):
    subprocess.run(["git", "clone", "--quiet", url, str(root)], check=True)
    subprocess.run(["git", "-C", str(root), "checkout", "--quiet", "--detach", revision],
                   check=True)


def plan(backends, workloads, caps, repeats, port):
    for repeat in range(repeats):
        shift = repeat % len(backends)
        cap_shift = repeat % len(caps)
        for workload in workloads:
            for cap in caps[cap_shift:] + caps[:cap_shift]:
                for backend in backends[shift:] + backends[:shift]:
                    yield backend, workload, cap, repeat, port, port + 1
                    port += 2


def latency_plan(writers, loads, repeats, port, mixes=SWEEP_MIXES, rank_orders=("sequential",)):
    for repeat in range(repeats):
        shift = repeat % len(SWEEP_BACKENDS)
        for count in SWEEP_CLIENTS:
            for mix in mixes:
                for load in sorted(loads):
                    order_shift = repeat % len(rank_orders)
                    for order in rank_orders[order_shift:] + rank_orders[:order_shift]:
                        for backend in SWEEP_BACKENDS[shift:] + SWEEP_BACKENDS[:shift]:
                            cap = 0 if backend == "native" else 16
                            yield Case(backend, "zipf", cap, repeat, port, port + 1,
                                       writers[:count], load // count, mix, order)
                            port += 2


def select_compilers(remote, nodes, requested, metadata):
    candidates = [requested] if requested else ["g++", *[f"g++-{i}" for i in range(16, 9, -1)],
                                                "clang++"]
    probe = shlex.quote((ROOT / "cmake/check_cxx20.cc").read_text())
    command = f"""
for candidate in {shlex.join(candidates)}; do
    executable=$(command -v -- "$candidate") || continue
    if error=$(printf '%s' {probe} | "$executable" -std=c++2a -x c++ -fsyntax-only - 2>&1); then
        printf 'SHERMAN_COMPILER=%s\\n' "$executable"
        "$executable" --version
        exit 0
    fi
    printf '%s: %s\\n' "$executable" "$error" >&2
done
echo 'No selected compiler can build C++20. Install g++-10 or newer (Ubuntu 20.04: sudo apt-get install g++-10), or pass --compiler with an available compiler.' >&2
exit 1
"""

    def select(node):
        log = metadata / f"compiler-{node.id}.log"
        try:
            output = remote.command(node, command, operation="Sherman C++20 compiler check")
        except (RuntimeError, TimeoutError) as exc:
            log.write_text(str(exc) + "\n")
            raise
        log.write_text(output)
        for line in output.splitlines():
            if line.startswith("SHERMAN_COMPILER="):
                return line.split("=", 1)[1]
        raise RuntimeError(f"compiler check on node {node.id} returned no compiler")

    return remote.parallel(nodes, select)


def bootstrap(remote, nodes, fixtures, servers, cache_host, metadata):
    script = (ROOT / "experiments/bootstrap_cloudlab.sh").read_text()

    def setup(node):
        modes = []
        if node.id in fixtures:
            modes.append("--sherman-build")
        elif node.id in servers:
            modes.append("--build")
        if node.id == cache_host:
            modes.append("--sherman-cache")
        command = " && ".join(shlex.join(["bash", "-c", script, "cloudlab-bootstrap", mode])
                              for mode in modes)
        log = metadata / f"bootstrap-{node.id}.log"
        try:
            output = remote.command(node, command, timeout=900, operation="Sherman dependency setup")
        except (RuntimeError, TimeoutError) as exc:
            log.write_text(str(exc) + "\n")
            raise
        log.write_text(output)

    remote.parallel(nodes, setup)


def stage(remote, nodes, fixtures, servers, deploy, compiler, metadata, build_jobs, build_timeout):
    build_nodes = tuple(node for node in nodes if node.id in fixtures or node.id in servers)
    compilers = select_compilers(remote, build_nodes, compiler, metadata)
    directory = shlex.quote(deploy)

    def run_stage(node, phase, commands):
        # Bound the remote compiler's lifetime independently of SSH.
        command = shlex.join(["timeout", "--kill-after=10s", f"{build_timeout}s",
                              "bash", "-c", " && ".join(commands)])
        message = shlex.quote(f"Sherman {phase} timed out after {build_timeout}s on node {node.id}")
        command += (f' || {{ rc=$?; if [ "$rc" -eq 124 ]; then echo {message} >&2; '
                    'fi; exit "$rc"; }')
        log = metadata / f"{phase}-{node.id}.log"
        try:
            output = remote.command(node, command, timeout=build_timeout + 30,
                                    operation=f"Sherman {phase}")
        except (RuntimeError, TimeoutError) as exc:
            log.write_text(str(exc) + "\n")
            raise
        log.write_text(output)

    with TemporaryDirectory(prefix="sherman-sources-", dir=ROOT / "results") as temporary:
        source = Path(temporary)
        checked_out(source / "sherman", "https://github.com/thustorage/Sherman.git",
                    SHERMAN_REV)
        subprocess.run(["git", "-C", str(source / "sherman"), "apply",
                        str(HERE / "upstream.patch")], check=True)
        checked_out(source / "cityhash", "https://github.com/google/cityhash.git",
                    CITYHASH_REV)

        def configure(node):
            remote.deploy(node, ROOT, deploy)
            if node.id not in compilers:
                return
            cxx = shlex.quote(compilers[node.id])
            command = (f"CXX={cxx} cmake -S . -B build -DCMAKE_BUILD_TYPE=Release "
                       "-DLOCK_BUILD_TESTS=OFF")
            if node.id in fixtures:
                remote.deploy(node, source / "sherman", deploy + "/upstream-sherman")
                remote.deploy(node, source / "cityhash", deploy + "/upstream-cityhash")
                command += (f" -DLOCK_SHERMAN_SOURCE={directory}/upstream-sherman"
                            f" -DSHERMAN_CITYHASH_INCLUDE={directory}/upstream-cityhash/src"
                            f" -DSHERMAN_CITYHASH_LIBRARY={directory}/upstream-cityhash/libcityhash.a")
            run_stage(node, "configure", [f"cd {directory}", command])

        def build(node):
            cxx = shlex.quote(compilers[node.id])
            commands = [f"cd {directory}"]
            if node.id in fixtures:
                commands += [
                    f"(cd upstream-cityhash && CXX={cxx} ./configure --disable-shared && "
                    f"{cxx} -O2 -I. -Isrc -c src/city.cc -o city.o && "
                    "ar rcs libcityhash.a city.o)",
                    f"cmake --build build --target lock_sherman_trial -j {build_jobs}",
                    "sha256sum build/lock_sherman_trial",
                ]
            if node.id in servers:
                commands += [f"cmake --build build --target lock_server -j {build_jobs}",
                             "sha256sum build/lock_server"]
            run_stage(node, "build", commands)

        print("Configuring Sherman on participating hosts", flush=True)
        remote.parallel(nodes, configure)
        print(f"Building Sherman ({build_jobs} compiler jobs per host)", flush=True)
        remote.parallel(build_nodes, build)


def cache_command(host, port, request, operation):
    end = time.monotonic() + 55
    while time.monotonic() < end:
        try:
            with socket.create_connection((host, port), timeout=2) as connection:
                connection.sendall(request)
                with connection.makefile("rb") as reply:
                    if operation(reply):
                        return
        except OSError:
            pass
        time.sleep(0.2)
    raise TimeoutError(f"Sherman memcached gate timed out on {host}:{port}")


def initialize_cache(host, port):
    cache_command(host, port, b"set serverNum 0 0 1\r\n0\r\n",
                  lambda reply: reply.readline() == b"STORED\r\n")


def wait_for_writer_count(host, port, count):
    expected = f"{count}\r\n".encode()

    def joined(reply):
        header = reply.readline()
        return header.startswith(b"VALUE serverNum ") and reply.readline() == expected

    cache_command(host, port, b"get serverNum\r\n", joined)


def summarize_trial(directory, workload, operations, writer_count, outstanding=1, cohort_cap=0,
                    update_percent=None, zipf_rank_order=None):
    messages = []
    updates = operations if update_percent is None else operations * update_percent // 100
    update_samples = []
    worst_p99 = 0
    borrowed = 0
    hottest_leaf_counts = set()
    for writer in range(writer_count):
        log = (directory / f"writer-{writer}.log").read_text()
        markers = [line.split() for line in log.splitlines() if line.startswith("SHERMAN_OK ")]
        if len(markers) != 1:
            raise ValueError(f"expected a verified result from writer {writer}")
        values = tuple(map(int, markers[0][1:]))
        if len(values) != 6 or values[:2] != (writer, operations) or values[2] <= 0:
            raise ValueError(f"invalid result from writer {writer}")
        if zipf_rank_order:
            ranks = [line.split()[1:] for line in log.splitlines()
                     if line.startswith("SHERMAN_ZIPF_RANKS ")]
            if len(ranks) != 1 or len(ranks[0]) != 2 or ranks[0][0] != zipf_rank_order:
                raise ValueError(f"invalid Zipf rank result from writer {writer}")
            hottest_leaf_counts.add(int(ranks[0][1]))
        if cohort_cap:
            cohort = [line.split()[1:] for line in log.splitlines()
                      if line.startswith("SHERMAN_COHORT ")]
            if len(cohort) != 1 or len(cohort[0]) != 2:
                raise ValueError(f"missing cohort result from writer {writer}")
            cap, count = map(int, cohort[0])
            min_grants = (updates + cohort_cap - 1) // cohort_cap
            if cap != cohort_cap or not 0 <= count <= updates - min_grants:
                raise ValueError(f"invalid cohort result from writer {writer}")
            borrowed += count
        with (directory / f"samples-{writer}.csv").open(newline="") as stream:
            reader = csv.DictReader(stream)
            if update_percent is None and reader.fieldnames == ["update_ns"]:
                times = [int(row["update_ns"]) for row in reader]
                update_samples.extend(times)
            elif update_percent is not None and reader.fieldnames == ["operation", "latency_ns"]:
                times = []
                writing = []
                for row in reader:
                    ns = int(row["latency_ns"])
                    times.append(ns)
                    if row["operation"] == "update":
                        writing.append(ns)
                    elif row["operation"] != "search":
                        raise ValueError("invalid Sherman operation")
                if len(writing) != updates:
                    raise ValueError("Sherman samples disagree with the requested update mix")
                update_samples.extend(writing)
            else:
                raise ValueError("invalid Sherman latency schema")
        if len(times) != operations or any(t <= 0 for t in times):
            raise ValueError("sample count or timings disagree with writer result")
        times.sort()
        worst_p99 = max(worst_p99, times[math.ceil(.99 * len(times)) - 1])
        messages.append(values)
    leaves = messages[0][3] if update_percent is not None else (1 if workload == "hot" else 37)
    keys = SWEEP_KEYS if update_percent is not None else (1 if workload == "hot" else 1024)
    if not 1 <= leaves <= keys:
        raise ValueError("invalid Sherman leaf count")
    total_updates = updates * writer_count
    total_operations = operations * writer_count
    hottest_share = None
    if zipf_rank_order:
        if len(hottest_leaf_counts) != 1 or not 0 <= min(hottest_leaf_counts) <= total_updates:
            raise ValueError("writers disagree on the hottest-leaf update count")
        if total_updates:
            hottest_share = min(hottest_leaf_counts) / total_updates
    layout = messages[0][4]
    if any(message[3:] != (leaves, layout, keys + total_updates) for message in messages):
        raise ValueError("writers disagree on the leaf layout or final values")
    elapsed = max(message[2] for message in messages)
    update_samples.sort()
    update_p99 = update_samples[math.ceil(.99 * len(update_samples)) - 1] / 1000 if update_samples else None
    return {"clients": writer_count, "outstanding_per_client": outstanding,
            "total_outstanding": writer_count * outstanding,
            "cohort_cap": cohort_cap, "cohort_borrowed_updates": borrowed,
            "operations": total_operations, "updates": total_updates, "searches": total_operations - total_updates,
            "update_percent": 100 if update_percent is None else update_percent,
            "zipf_rank_order": zipf_rank_order, "hottest_leaf_update_share": hottest_share,
            "preloaded_keys": keys, "leaves": leaves, "layout": layout, "elapsed_ns": elapsed,
            "updates_per_second": total_updates * 1e9 / elapsed, "update_p99_us": update_p99,
            "operations_per_second": total_operations * 1e9 / elapsed,
            "worst_client_p99_us": worst_p99 / 1000}


def trial(remote, topo, deploy, out, case, operations):
    backend, workload, cohort_cap, repeat, cache_port, lock_port, writers, outstanding, mix, order = case
    name = f"{repeat + 1:02d}-{workload}-{backend}"
    if cohort_cap:
        name += f"-c{cohort_cap}"
    if mix is not None:
        name += f"-{len(writers)}h-{len(writers) * outstanding}slots-u{mix}"
        if order == "shuffled":
            name += "-shuffled"
    directory = out / "trials" / name
    directory.mkdir(parents=True)
    folder = f"{deploy}/runs/{name}"
    leader = topo.replicas[0]
    memory = topo.by_id(leader)
    replica_ids = (leader,) if backend == "declock" else topo.replicas
    peers = ",".join(f"{node}@{topo.by_id(node).rdma_ip}" for node in (*replica_ids, *writers))
    mem_ip = memory.rdma_ip
    epoch = time.time_ns() // 1000 - 10_000_000
    locks = SWEEP_LOCKS if mix is not None else (1 if workload == "hot" else 64)
    network = [f"--peers={peers}", f"--tcp-port={lock_port}", f"--ib-port={topo.ib_port}",
               f"--device={topo.device}", "--replicas=" + ",".join(map(str, replica_ids))]
    writer_count = len(writers)
    slots = [f"--writer-count={writer_count}", f"--outstanding-per-client={outstanding}"]
    fixed = [f"--handoff-epoch-us={epoch}", "--handoff-lease-us=50000",
             "--handoff-clock-error-us=1000", "--handoff-work-bound-us=5000"]
    write_json(directory / "settings.json", dict(backend=backend, workload=workload, repeat=repeat,
               operations_per_writer=operations, updates_per_writer=operations * (mix or 100) // 100,
               update_percent=100 if mix is None else mix,
               zipf_rank_order=order, zipf_permutation_seed=ZIPF_PERMUTATION_SEED if order == "shuffled" else None,
               preloaded_keys=SWEEP_KEYS if mix is not None else (1 if workload == "hot" else 1024),
               writers=writers, outstanding_per_client=outstanding,
               total_outstanding=writer_count * outstanding, cohort_cap=cohort_cap, lock_hosts=(
                   [] if backend in NATIVE else replica_ids), memcached_port=cache_port,
               tree_read_atomic_depth=4 if mix is not None else 1,
               client_lock_read_atomic_depth=(4 if (backend == "declock" or
                    (backend == "hamu" and mix is not None)) else None if backend in NATIVE else 1),
               lock_port=lock_port, ha_mu_epoch_us=epoch if backend == "hamu" else None))
    launch = "timeout --kill-after=5s 180s "
    processes = []
    pool = ThreadPoolExecutor(max_workers=writer_count)

    def start(node, scratch, argv, *, log=None, memlock=None, wait=False):
        command = launch + shlex.join(argv)
        return launch_process(remote, node, deploy, scratch, command,
                              log or "node.log", "pid", memlock_kib=memlock,
                              wait_timeout=190 if wait else None)

    def run_writer(rank):
        node = topo.by_id(writers[rank])
        parent = f"{folder}/writer-{rank}"
        scratch = f"{parent}/run"
        conf = shlex.quote(f"{parent}/memcached.conf")
        remote.command(node, f"mkdir -p {shlex.quote(scratch)} && "
                       f"printf '%s\\n' {shlex.quote(mem_ip)} {cache_port} > {conf}")
        args = [f"--backend={backend}", f"--workload={workload}", f"--updates={operations}",
                f"--writer={rank}", f"--node-id={node.id}", f"--cohort-cap={cohort_cap}",
                *slots, *network]
        if mix is not None:
            args += ["--key-sweep=1", f"--update-percent={mix}", f"--zipf-rank-order={order}"]
        if backend == "hamu":
            args += fixed
        env = ["env", f"SHERMAN_DEVICE={topo.device}", f"SHERMAN_IB_PORT={topo.ib_port}",
               f"SHERMAN_DATA_DEPTH={4 if mix is not None else 1}",
               "stdbuf", "-oL", "-eL", deploy + "/build/lock_sherman_trial", *args]
        start(node, scratch, ["bash", "-c", f"cd {shlex.quote(scratch)} && exec {shlex.join(env)}"],
              memlock=3 * 1024 * 1024, wait=True)

    try:
        cache_folder = f"{folder}/cache"
        processes.append((memory, cache_folder, "cache.log"))
        start(memory, cache_folder, ["memcached", "-l", mem_ip, "-p", str(cache_port),
                                     "-U", "0", "-m", "16"])
        initialize_cache(mem_ip, cache_port)
        if backend == "declock":
            path = f"{folder}/locks"
            processes.append((memory, path, f"lock-{leader}.log"))
            start(memory, path, [deploy + "/build/lock_sherman_trial", "--backend=declock",
                                 "--memory=1", f"--node-id={leader}", *slots, *network],
                  memlock=256 * 1024)
        elif backend not in NATIVE:
            for replica in replica_ids:
                node = topo.by_id(replica)
                path = f"{folder}/locks"
                processes.append((node, path, f"lock-{replica}.log"))
                args = [deploy + "/build/lock_server",
                        f"--backend={'handoff' if backend == 'hamu' else backend}",
                        f"--node-id={replica}", f"--locks={locks}", "--memory-mib=512",
                        "--clients=" + ",".join(map(str, writers)), *network]
                if backend != "cas":
                    args += ["--mu-lanes=2", "--replication-batch=16"]
                if backend == "hamu":
                    args += [*fixed, "--handoff-inflight-window=256", "--prepared-window=64",
                             "--handoff-batch-release-acks=1"]
                    if mix is not None:
                        args.append("--leader-read-atomic-depth=4")
                start(node, path, args, memlock=540 * 1024)
        futures = []
        for rank, node in enumerate(writers):
            processes.append((topo.by_id(node), f"{folder}/writer-{rank}/run", f"writer-{rank}.log"))
            futures.append(pool.submit(run_writer, rank))
            # Sherman allocates DSM ranks in registration order.
            if rank + 1 < writer_count:
                wait_for_writer_count(mem_ip, cache_port, rank + 1)
        for future in as_completed(futures):
            future.result()
        for rank, node in enumerate(writers):
            remote.collect(topo.by_id(node), f"{folder}/writer-{rank}/run/samples.csv",
                           directory / f"samples-{rank}.csv")
    finally:
        errors = []
        for node, path, log in reversed(processes):
            try:
                kill_node(remote, node, path)
            except Exception as exc:
                errors.append(f"cleanup {node.id}: {exc}")
            try:
                remote.collect(node, path + "/node.log", directory / log)
            except Exception as exc:
                errors.append(f"collect {log}: {exc}")
        pool.shutdown(wait=True)
        if errors:
            (directory / "collection.log").write_text("\n".join(errors) + "\n")
    return dict(backend=backend, workload=workload, repeat=repeat + 1,
                **summarize_trial(directory, workload, operations, writer_count, outstanding,
                                  cohort_cap, mix, order))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--topology", type=Path, required=True)
    clients = parser.add_mutually_exclusive_group()
    clients.add_argument("--client-count", type=int,
                         help="select this many writer hosts from the topology (default: 2)")
    clients.add_argument("--writers", nargs="+", type=int, help="select explicit writer host IDs")
    parser.add_argument("--backend", action="append", choices=BACKENDS)
    parser.add_argument("--workload", action="append", choices=WORKLOADS)
    parser.add_argument("--repeats", type=int, help="repeats per setting (default: 3, or 1 for the latency sweep)")
    parser.add_argument("--updates", type=int, help="operations per writer (default: 100000, or 40000 for the latency sweep)")
    parser.add_argument("--outstanding-per-client", type=int,
                        help=f"concurrent update slots per client (1..{MAX_OUTSTANDING}, default: 1)")
    parser.add_argument("--cohort-cap", type=int, action="append",
                        help=f"updates per local cohort for HaMu and DecLock (0..{MAX_COHORT_CAP}); repeat to sweep")
    parser.add_argument("--latency-sweep", action="store_true",
                        help="sweep Sherman native, HaMu, and DecLock over Zipf update/search mixes")
    parser.add_argument("--sweep-load", type=int, action="append", choices=SWEEP_LOADS,
                        help="limit --latency-sweep to selected cluster-wide loads; repeat as needed")
    parser.add_argument("--sweep-update-percent", type=int, action="append", choices=SWEEP_MIXES,
                        help="limit --latency-sweep to selected update mixes; repeat as needed")
    parser.add_argument("--zipf-rank-order", action="append", choices=ZIPF_RANK_ORDERS,
                        help="map Zipf ranks to sequential or shuffled keys in --latency-sweep")
    parser.add_argument("--first-port", type=int, default=28725)
    parser.add_argument("--compiler", help="C++ compiler on every build host (default: auto-detect)")
    parser.add_argument("--build-jobs", type=int, default=4,
                        help="parallel compiler jobs per build host (default: 4)")
    parser.add_argument("--build-timeout", type=int, default=1200,
                        help="timeout in seconds per host for configure or build (default: 1200)")
    parser.add_argument("--bootstrap", action="store_true",
                        help="install missing Ubuntu/Debian build and memcached packages (requires sudo -n)")
    parser.add_argument("--identity")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    topo = Topology.load(args.topology)
    if len(topo.replicas) != 3:
        parser.error("the Sherman fixture requires three configured replica hosts")
    writer_limit = min(MAX_WRITERS, len(topo.clients))
    if writer_limit < 2:
        parser.error("the Sherman fixture needs at least two client hosts")
    repeats = args.repeats if args.repeats is not None else (1 if args.latency_sweep else 3)
    operations = args.updates if args.updates is not None else (40_000 if args.latency_sweep else 100_000)
    if not 1 <= repeats <= 100 or not 1 <= operations <= 10_000_000:
        parser.error("invalid repeats or operation count")
    if args.latency_sweep:
        if any(flag is not None for flag in (args.writers, args.client_count, args.backend,
                                             args.workload, args.cohort_cap, args.outstanding_per_client)):
            parser.error("--latency-sweep sets the clients, backends, workload, slots, and cohort caps")
        if writer_limit < max(SWEEP_CLIENTS):
            parser.error("--latency-sweep needs ten client hosts")
        writers = tuple(topo.clients[:max(SWEEP_CLIENTS)])
        backends = SWEEP_BACKENDS
        caps = [0, 16]
        loads = args.sweep_load or SWEEP_LOADS
        mixes = args.sweep_update_percent or SWEEP_MIXES
        rank_orders = args.zipf_rank_order or ("sequential",)
        if len(loads) != len(set(loads)) or max(loads) // min(SWEEP_CLIENTS) > operations:
            parser.error("sweep loads must be distinct and fit the per-host operation count")
        if len(mixes) != len(set(mixes)) or len(rank_orders) != len(set(rank_orders)):
            parser.error("sweep update mixes and Zipf rank orders must be distinct")
        cases = list(latency_plan(writers, loads, repeats, args.first_port, mixes, rank_orders))
        plot_scripts = ("plot_latency_sweep.py", "plot_sherman_paper.py")
    else:
        if args.sweep_load or args.sweep_update_percent or args.zipf_rank_order:
            parser.error("sweep loads, update mixes, and Zipf rank orders require --latency-sweep")
        count = args.client_count if args.client_count is not None else 2
        if args.writers is None and not 2 <= count <= writer_limit:
            parser.error(f"--client-count must be between 2 and {writer_limit}")
        writers = tuple(args.writers or topo.clients[:count])
        if (not 2 <= len(writers) <= writer_limit or len(set(writers)) != len(writers) or
                not set(writers).issubset(topo.clients)):
            parser.error(f"select 2 to {writer_limit} distinct writer IDs from the topology clients")
        caps = args.cohort_cap or [0]
        if len(caps) != len(set(caps)) or any(not 0 <= cap <= MAX_COHORT_CAP for cap in caps):
            parser.error(f"cohort caps must be distinct values in 0..{MAX_COHORT_CAP}")
        backends = args.backend or [backend for backend in BACKENDS if not any(caps) or backend in COHORT_BACKENDS]
        if any(caps) and set(backends) - COHORT_BACKENDS:
            parser.error("positive cohort caps are supported by HaMu and DecLock")
        workloads = args.workload or list(WORKLOADS)
        if len(backends) != len(set(backends)) or len(workloads) != len(set(workloads)):
            parser.error("duplicate backend or workload")
        outstanding = args.outstanding_per_client if args.outstanding_per_client is not None else 1
        if not 1 <= outstanding <= min(MAX_OUTSTANDING, operations):
            parser.error(f"--outstanding-per-client must be between 1 and {min(MAX_OUTSTANDING, operations)}")
        cases = [Case(*entry, writers, outstanding)
                 for entry in plan(backends, workloads, caps, repeats, args.first_port)]
        plot_scripts = ("plot_sherman.py",)
    if args.build_jobs < 1 or args.build_timeout < 1:
        parser.error("build jobs and build timeout must be positive")
    if not 1024 <= args.first_port or args.first_port + 2 * len(cases) > 65536:
        parser.error("trial ports do not fit")
    if args.dry_run:
        for case in cases:
            print(f"{case.repeat + 1:02d} {case.workload:7s} {case.backend:12s} writers={case.writers} "
                  f"slots={len(case.writers) * case.outstanding} update%={case.update_percent or 100} "
                  f"ranks={case.zipf_rank_order or 'leaf'} "
                  f"operations/writer={operations} cohort-cap={case.cohort_cap} "
                  f"cache={case.cache_port} lock={case.lock_port}")
        return

    (ROOT / "results").mkdir(exist_ok=True)
    if args.output:
        out = args.output.resolve()
        out.mkdir(parents=True)
    else:
        out = Path(mkdtemp(prefix="sherman-", dir=ROOT / "results"))
    archive = out.with_name(out.name + ".tar.gz")
    if archive.exists():
        parser.error("choose an output with an unused archive name")
    meta = out / "metadata"
    meta.mkdir()
    shutil.copyfile(args.topology, meta / "topology.json")
    for script in plot_scripts:
        shutil.copyfile(HERE / script, out / script)
    current = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    dirty = subprocess.check_output(["git", "status", "--porcelain"], cwd=ROOT, text=True)
    patch = hashlib.sha256((HERE / "upstream.patch").read_bytes()).hexdigest()
    write_json(meta / "source.json", {"lock": current, "lock_dirty": bool(dirty),
               "sherman": SHERMAN_REV, "cityhash": CITYHASH_REV, "sherman_patch_sha256": patch,
               "compiler": args.compiler, "writers": writers,
               "latency_sweep": args.latency_sweep, "operations_per_writer": operations,
               "outstanding_per_client": None if args.latency_sweep else outstanding, "cohort_caps": caps,
               "sweep_loads": sorted(loads) if args.latency_sweep else None,
               "sweep_update_percents": mixes if args.latency_sweep else None,
               "zipf_rank_orders": rank_orders if args.latency_sweep else None,
               "build_jobs": args.build_jobs, "build_timeout": args.build_timeout})
    if dirty:
        (meta / "worktree.diff").write_text(subprocess.check_output(
            ["git", "diff", "HEAD"], cwd=ROOT, text=True))
    remote = Remote(topo.ssh_user, args.identity, local_node_id=topo.controller_node_id)
    deploy = f"/tmp/lock-sherman-{current[:8]}-{time.time_ns()}"
    servers = set(topo.replicas) if any(b not in NATIVE | {"declock"} for b in backends) else set()
    fixtures = set(writers)
    if "declock" in backends:
        fixtures.add(topo.replicas[0])
    cache_host = topo.replicas[0]
    active = tuple(topo.by_id(node) for node in sorted(servers | fixtures | {cache_host}))
    rows = []
    layouts = {}
    try:
        if args.bootstrap:
            print("Checking CloudLab packages on participating hosts", flush=True)
            bootstrap(remote, active, fixtures, servers, cache_host, meta)
        remote.command(topo.by_id(cache_host),
                       "command -v memcached || { echo 'Install memcached on this node or rerun with --bootstrap.' >&2; exit 1; }",
                       operation="Sherman memcached check")
        stage(remote, active, fixtures, servers, deploy, args.compiler, meta,
              args.build_jobs, args.build_timeout)
        with (out / "summary.csv").open("w", newline="") as stream:
            writer = None
            for case in cases:
                print(f"{case.repeat + 1:02d} {case.workload} {case.backend} "
                      f"hosts={len(case.writers)} slots={len(case.writers) * case.outstanding} "
                      f"update%={case.update_percent or 100} ranks={case.zipf_rank_order or 'leaf'} "
                      f"cohort-cap={case.cohort_cap}", flush=True)
                row = trial(remote, topo, deploy, out, case, operations)
                layout = (row["leaves"], row["layout"])
                if layouts.setdefault(row["preloaded_keys"], layout) != layout:
                    raise ValueError("leaf layout changed between trials")
                rows.append(row)
                if writer is None:
                    writer = csv.DictWriter(stream, fieldnames=list(row))
                    writer.writeheader()
                writer.writerow(row)
                stream.flush()
        for script in plot_scripts:
            subprocess.run([sys.executable, str(out / script), str(out)], check=True)
    except BaseException as exc:
        write_json(meta / "status.json", {"valid_trials": len(rows), "error": str(exc)})
        raise
    else:
        write_json(meta / "status.json", {"valid_trials": len(rows), "error": None})
    finally:
        with tarfile.open(archive, "w:gz") as tar:
            tar.add(out, arcname=out.name)
        controller = topo.by_id(topo.controller_node_id)
        print(f"TARBALL {archive}", flush=True)
        print("DOWNLOAD " + shlex.join(["scp", f"{topo.ssh_user}@{controller.ssh_host}:{archive}", "."]),
              flush=True)


if __name__ == "__main__":
    main()
