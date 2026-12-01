"""Compare empty critical sections from light load through overload on CloudLab."""

import argparse
import csv
import json
import re
import shlex
import subprocess
import sys
import tarfile
from pathlib import Path
from tempfile import mkdtemp

from handoff_bottlenecks import write_client_subset

ROOT = Path(__file__).resolve().parents[1]
BASELINE_BRANCH = "bench/declock-shiftlock-local-cohort"
BASELINE_REVISION = "5ddf01570372012d22056f5746cd117e14666d8a"
LOADS = (40, 80, 160, 320, 640, 960, 1280)
CONTROLS = (160, 640, 1280)
RATE = "aggregate_pairs_per_second"


def plan(hosts, workload, fixed):
    zipf = workload == "zipf_0.99"
    cap = 16 if zipf else 4
    lanes = 2 if hosts == 10 or zipf else 4
    handoff = dict(fixed, mu_lanes=lanes)
    declock = dict(memory_shards=3, read_atomic_depth=4, cql_prefetch="successor")
    shiftlock = dict(memory_shards=3, read_atomic_depth=1, shift_retry_base_ns=4000 if zipf else 1000)
    # Same load and critical-section work across the five systems.
    yield "cas", "CAS", {}, LOADS, 4
    yield "mu", "Mu L2", dict(mu_lanes=2, mu_inflight_window=512), LOADS, 4
    for cohort_cap in (0, cap):
        yield "handoff", f"Handoff L{lanes} C{cohort_cap}", dict(
            handoff, handoff_local_cohort_max=cohort_cap), LOADS, 4
    yield "declock", f"DecLock D4 C{cap}", dict(declock, local_cohort_max=cap), LOADS, 4
    retry_us = shiftlock["shift_retry_base_ns"] // 1000
    yield "shiftlock", f"ShiftLock C{cap} R{retry_us}", dict(
        shiftlock, local_cohort_max=cap), LOADS, 4
    # Local FIFO and cohort-cap controls are enough to separate their effects.
    for cohort_cap in (1, 4 if zipf else 16):
        yield "handoff", f"Handoff L{lanes} C{cohort_cap}", dict(
            handoff, handoff_local_cohort_max=cohort_cap), CONTROLS, 4
    yield "declock", "DecLock D4 C1", dict(declock, local_cohort_max=1), CONTROLS, 4
    yield "shiftlock", f"ShiftLock C1 R{retry_us}", dict(
        shiftlock, local_cohort_max=1), CONTROLS, 4
    if zipf:
        yield "shiftlock", "ShiftLock C16 R1", dict(
            shiftlock, local_cohort_max=16, shift_retry_base_ns=1000), (320, 640, 1280), 4
        yield "cas", "CAS (1 worker)", {}, (20,), 1


def baseline_checkout(path):
    present = subprocess.run(["git", "cat-file", "-e", f"{BASELINE_REVISION}^{{commit}}"],
                             cwd=ROOT, stderr=subprocess.DEVNULL).returncode == 0
    if not present:
        subprocess.run(["git", "fetch", "origin", f"refs/heads/{BASELINE_BRANCH}"],
                       cwd=ROOT, check=True, stdout=sys.stderr)
    subprocess.run(["git", "worktree", "add", "--detach", str(path), BASELINE_REVISION],
                   cwd=ROOT, check=True, stdout=sys.stderr)


def run_suite(tree, out, topology, suite, remote_dir, reuse, dry_run):
    path = out / f"{suite['name']}.json"
    path.write_text(json.dumps(suite, indent=2) + "\n")
    log = path.with_suffix(".log")
    cmd = [sys.executable, "-u", "experiments/run.py", "--topology", str(topology),
           "--suite", str(path), "--remote-dir", remote_dir, "--keep-going"]
    if reuse:
        cmd += ["--skip-deploy", "--skip-build"]
    if dry_run:
        cmd += ["--dry-run"]
    print(f"Running {suite['name']} ({len(suite['outstanding'])} trials)", file=sys.stderr, flush=True)
    with log.open("w") as stream:
        status = subprocess.run(cmd, cwd=tree, stdout=stream, stderr=subprocess.STDOUT).returncode
    lines = log.read_text().splitlines()
    setup = next((line for line in lines if line.startswith("SETUP output=")), "")
    directory = Path(setup.split(" deployment=", 1)[0][len("SETUP output="):]) if setup else None
    if directory and directory.parent != tree / "results":
        raise RuntimeError(f"unexpected result directory in {log}")
    return directory, status, any(line.startswith("PLAN ") for line in lines), log


def trial_rows(run, hosts, label):
    if not run or not (run / "summary.csv").exists():
        return []
    manifests = {}
    for path in run.glob("*/manifest.json"):
        manifest = json.loads(path.read_text())
        if manifest["valid"] and "client_results" in manifest:
            manifests[manifest["case"]["outstanding"]] = manifest["client_results"]
    with (run / "summary.csv").open(newline="") as stream:
        rows = list(csv.DictReader(stream))
    for row in rows:
        outstanding = int(row["outstanding"])
        clients = manifests[outstanding]
        if len(clients) != hosts:
            raise ValueError(f"unexpected client count in {run}")
        row.update(config=label, hosts=hosts, slots=hosts * int(row["workers"]) * outstanding,
                   run=run.name,
                   local_pairs=int(row.get("borrowed_pairs", 0)) +
                   sum(client.get("local_pairs", 0) for client in clients),
                   total_p999_worst_us=max(c["total_p999_ns"] for c in clients) / 1000)
    return rows


def write_tables(out, rows):
    header = f"{'hosts':>5} {'workload':<9} {'configuration':<23} {'slots':>5}"
    throughput = ["Throughput (M pairs/s)", f"{header} {'rate':>9} {'local pairs %':>13}"]
    latency = ["Full-pair latency (µs), client p50 range and worst-client tails",
               f"{header} {'p50 range':>17} {'p99':>10} {'p99.9':>10}"]
    for row in rows:
        left = f"{row['hosts']:>5} {row['distribution']:<9} {row['config']:<23} {row['slots']:>5}"
        local = 100 * row["local_pairs"] / int(row["completed"])
        throughput.append(f"{left} {float(row[RATE]) / 1e6:9.3f} {local:13.1f}")
        lo, hi = (float(row[f"total_p50_{edge}_us"]) for edge in ("min", "max"))
        p50 = f"{lo:.1f}–{hi:.1f}"
        latency.append(f"{left} {p50:>17} {float(row['total_p99_worst_us']):10.1f} "
                       f"{row['total_p999_worst_us']:10.1f}")
    tables = "\n".join(throughput + [""] + latency) + "\n"
    (out / "tables.txt").write_text(tables)
    print(tables, end="", flush=True)
    if rows:
        fields = list(dict.fromkeys(key for row in rows for key in row))
        with (out / "results.csv").open("w", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=fields)
            writer.writeheader()
            writer.writerows(rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--topology", type=Path, default=ROOT / "experiments/topologies/apt13.json")
    parser.add_argument("--hosts", nargs="+", type=int, choices=(5, 10), default=(10, 5))
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    hosts_to_test = sorted(set(args.hosts), reverse=True)
    topology = json.loads(args.topology.read_text())
    if len(topology["clients"]) < max(hosts_to_test):
        parser.error("topology has too few clients")
    if topology["controller_node_id"] not in topology["replicas"] + topology["clients"][:min(hosts_to_test)]:
        parser.error("the controller must be in each selected topology")
    results = ROOT / "results"
    results.mkdir(exist_ok=True)
    out = Path(mkdtemp(prefix="lock-tail-sweep-", dir=results))
    print(f"Results and logs: {out}", file=sys.stderr, flush=True)

    baseline = out / "baseline"
    baseline_checkout(baseline)
    trees = (ROOT, baseline)
    suffix = out.name.rsplit("-", 1)[-1]
    deployments = {}
    for tree in trees:
        commit = subprocess.check_output(["git", "rev-parse", "--short=12", "HEAD"], cwd=tree, text=True).strip()
        deployments[tree] = f"/tmp/lock-{commit}-{suffix}"
    fixed = dict(handoff_inflight_window=256, prepared_window=64, handoff_marker_batch=16,
                 fixed_handoff=dict(lease_us=50_000, clock_error_us=1000, work_bound_us=5000,
                                    release_markers="leader", batch_release_acks=True))
    base = dict(locks=1000, replicas=3, critical_section_ops=0, replication_batch=16,
                server_memory_mib=1024, latency_sample_capacity=15_000_000,
                warmup_seconds=1, duration_seconds=6, watchdog_seconds=30, repetitions=1, seed=2026)
    built = {}
    runs = set()
    rows = []
    failed = []
    try:
        for hosts in hosts_to_test:
            subset = out / f"topology-{hosts}.json"
            write_client_subset(subset, args.topology, hosts)
            for workload in ("uniform", "zipf_0.99"):
                for backend, label, settings, loads, workers in plan(hosts, workload, fixed):
                    tree = baseline if backend in ("declock", "shiftlock") else ROOT
                    tag = re.sub(r"[^a-z0-9]+", "-", label.lower()).strip("-")
                    name = f"{hosts}h-{workload}-{tag}"
                    suite = dict(base, name=name, backends=[backend], distributions=[workload],
                                 workers=[workers], outstanding=[load // (hosts * workers) for load in loads],
                                 **settings)
                    run, status, configured, log = run_suite(
                        tree, out, subset, suite, deployments[tree],
                        built.get(tree, 0) >= hosts, args.dry_run)
                    if run:
                        runs.add(run)
                    if configured:
                        built[tree] = max(built.get(tree, 0), hosts)
                    data = trial_rows(run, hosts, label)
                    rows.extend(data)
                    if status or (not args.dry_run and len(data) != len(loads)):
                        failed.append(log.name)
                        print(f"Incomplete suite. See {log}", file=sys.stderr, flush=True)
    finally:
        write_tables(out, rows)
        (out / "status.json").write_text(json.dumps(dict(successful_trials=len(rows), failed=failed,
                                                         dry_run=args.dry_run), indent=2) + "\n")
        archive = out.with_suffix(".tar.gz")
        with tarfile.open(archive, "w:gz") as tar:
            for path in sorted(out.iterdir()):
                if path.is_file():
                    tar.add(path, arcname=f"campaign/{path.name}")
            for run in sorted(runs):
                tar.add(run, arcname=f"runs/{run.name}")
        controller = next(n for n in topology["nodes"] if n["id"] == topology["controller_node_id"])
        host = f"{topology.get('ssh_user', 'tsengle')}@{controller['ssh_host']}"
        print(f"TARBALL {archive}")
        print(f"DOWNLOAD scp {shlex.quote(f'{host}:{archive}')} .")
    return int(bool(failed))


if __name__ == "__main__":
    sys.exit(main())
