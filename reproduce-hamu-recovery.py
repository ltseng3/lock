#!/usr/bin/env python3
"""Run and plot the two HaMu recovery experiments on a CloudLab controller."""

import argparse
import csv
import json
import math
import secrets
import shlex
import subprocess
import sys
import tarfile
from collections import defaultdict
from pathlib import Path
from statistics import median
from tempfile import mkdtemp


ROOT = Path(__file__).resolve().parent
EXPERIMENTS = ROOT / "experiments"
LOADS = (40, 80, 160, 320, 640, 960, 1280)
SCENARIOS = ("leader", "client-then-leader", "leader-then-client", "overlap")
PEAK = {"uniform": (5, 4, 4, "uniform"), "zipf": (10, 2, 16, "zipf_0.99")}
KILL_TIMES = (2000, 5000)


def peak_suite(template, workload, slots, kill=None):
    hosts, lanes, cap, distribution = PEAK[workload]
    fixed = dict(template["fixed_handoff"], release_markers="leader", batch_release_acks=True)
    if kill is not None:
        fixed["leader_crash_ms"] = kill
    return dict(
        template, locks=10_000, distributions=[distribution], workers=[4],
        outstanding=[count // (hosts * 4) for count in slots], mu_lanes=lanes,
        handoff_local_cohort_max=cap, server_memory_mib=1024,
        latency_sample_capacity=15_000_000, duration_seconds=7, fixed_handoff=fixed,
        recovery_study=dict(group="peak", workload=workload, scenario="leader" if kill else "none"),
    )


def choose_peak(run, hosts):
    rates = defaultdict(list)
    with (run / "summary.csv").open(newline="") as stream:
        for row in csv.DictReader(stream):
            slots = hosts * int(row["workers"]) * int(row["outstanding"])
            rates[slots].append(float(row["aggregate_pairs_per_second"]))
    complete = [slots for slots, values in rates.items() if len(values) == 3]
    return max(complete, key=lambda slots: median(rates[slots])) if complete else None


def render(work, runs):
    campaign = work / "campaign"
    import plot_recovery as upstream
    import matplotlib.pyplot as plt
    import numpy as np

    trials = [t for t in upstream.load_trials(runs)
              if t.manifest["valid"] and t.traces]
    peaks = json.loads((campaign / "peak-loads.json").read_text())
    colors = ("#256494", "#008c73", "#a35231")
    rows = []

    def trace(axis, trial, panel, ms, color, label, reference):
        reporters = len(trial.traces)
        rates = trial.series(ms / 1000) * reporters
        axis.plot(ms, rates / 1e6, color=color, linewidth=1.45, label=label)
        anchor = trial.anchor
        events = {kind: (ns - anchor) / 1e6 for kind, ns in trial.events.items()}
        exit_ns = trial.manifest.get("injection", {}).get("leader", {}).get("exit_unix_ns")
        exit_ms = (exit_ns - anchor) / 1e6 if exit_ns is not None else None
        for time, rate in zip(ms, rates):
            rows.append((panel, trial.manifest["name"], trial.manifest["case"]["repeat"] + 1,
                         trial.offered_clients, trial.outstanding, reporters, time,
                         float(rate) if math.isfinite(rate) else None, reference,
                         events.get("leader"), exit_ms, events.get("client")))
        return events, exit_ms

    def figure(title):
        fig, axes = plt.subplots(2, 2, figsize=(12, 6.6), sharex=True, sharey=True)
        fig.subplots_adjust(left=.10, right=.98, bottom=.16, top=.83, hspace=.37, wspace=.15)
        fig.suptitle(title, fontsize=19, fontweight="bold")
        for ax in axes.flat:
            ax.grid(axis="y", alpha=.25)
        return fig, axes

    def baseline(axis, rate):
        if rate is not None:
            axis.axhline(rate / 1e6, color="#69747b", linestyle="--", linewidth=1.2,
                        label="Median no-fault goodput")

    fig, axes = figure("Leader crash recovery at peak load")
    peak_trials = [t for t in trials if t.study["group"] == "peak"]
    for row, (workload, (hosts, lanes, _, _)) in enumerate(PEAK.items()):
        slots = peaks.get(workload)
        subset = [t for t in peak_trials if t.study["workload"] == workload and t.outstanding == slots]
        rates = [t.manifest["summary"]["aggregate_pairs_per_second"] for t in subset if not t.events]
        ref = median(rates) if rates else None
        for column, kill in enumerate(KILL_TIMES):
            ax = axes[row, column]
            baseline(ax, ref)
            ax.set_title(f"{workload.capitalize()} · {hosts} clients · {lanes} lanes · kill at {kill / 1000:g} s")
            crashes = [t for t in subset if t.events and t.suite["fixed_handoff"]["leader_crash_ms"] == kill]
            for t in sorted(crashes, key=lambda t: t.manifest["case"]["repeat"]):
                repeat = t.manifest["case"]["repeat"]
                trace(ax, t, f"peak-{workload}-{kill}", np.arange(-450, 2001, 10),
                      colors[repeat], f"Crash run {repeat + 1}", ref)
            ax.axvline(0, color="#913352", linewidth=1, label="SIGKILL")
            ax.set_xlim(-450, 2000)
    fig.text(.5, .895, "10,000 keys · three crash repetitions per panel · 10 ms bins",
             ha="center", color="#515b62")
    fig.text(.5, .085, "Time from leader SIGKILL (ms)", ha="center")
    fig.text(.025, .5, "Aggregate goodput (M pairs/s, 10 ms bins)", va="center", rotation=90)
    legend = {}
    for ax in axes.flat:
        handles, labels = ax.get_legend_handles_labels()
        legend.update(zip(labels, handles))
    items = [label for label in ("Crash run 1", "Crash run 2", "Crash run 3",
                                 "Median no-fault goodput", "SIGKILL") if label in legend]
    fig.legend([legend[label] for label in items], items, loc="lower center", ncol=5, frameon=False)
    axes[0, 0].set_ylim(bottom=0)
    fig.savefig(campaign / "handoff-peak-leader-recovery.pdf")
    plt.close(fig)

    fig, axes = figure("Zipf goodput around the fault")
    zipf = [t for t in trials if t.study["group"] == "scenarios" and t.study["workload"] == "zipf"]
    rates = [t.window_rates()[0] for t in zipf if not t.events]
    rates = [rate for rate in rates if rate is not None]
    reference_per_client = median(rates) if rates else None
    for ax, scenario in zip(axes.flat, SCENARIOS):
        group = [t for t in zipf if t.study["scenario"] == scenario]
        if not group:
            ax.set_title(upstream.LABELS[scenario])
            continue
        group.sort(key=lambda t: t.manifest["summary"]["aggregate_pairs_per_second"])
        t = group[len(group) // 2]
        reporters = len(t.traces)
        ref = reference_per_client * reporters if reference_per_client is not None else None
        ax.set_title(f"{upstream.LABELS[scenario]} · {reporters} reporting clients")
        baseline(ax, ref)
        events, exit_ms = trace(ax, t, scenario, np.arange(-400, 1501, 10), colors[0], "Goodput", ref)
        for kind, position in events.items():
            ax.axvline(position, color=upstream.COLORS[kind], alpha=.8, linewidth=1)
            ax.annotate(f"{kind} kill", (position, .94 if kind == "leader" else .81),
                        xycoords=ax.get_xaxis_transform(), xytext=(4, 0), textcoords="offset points",
                        color=upstream.COLORS[kind], fontsize=9)
        if exit_ms is not None:
            ax.axvline(exit_ms, color=upstream.COLORS["leader"], alpha=.55, linestyle=":")
        ax.set_xlim(-450, 1550)
    fig.text(.5, .895, "Dotted red = leader exit observed · dashed = no-fault rate scaled to reporter count",
             ha="center", color="#515b62")
    fig.text(.5, .06, "Time from first SIGKILL (ms, aligned across hosts)", ha="center")
    fig.text(.025, .5, "Reported-client goodput (M pairs/s, 10 ms bins)", va="center", rotation=90)
    axes[0, 0].set_ylim(bottom=0)
    fig.savefig(campaign / "handoff-zipf-recovery-throughput.pdf")
    plt.close(fig)

    with (campaign / "recovery-points.csv").open("w", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(("panel", "trial", "repeat", "client_hosts", "outstanding", "reporting_clients",
                         "ms_from_first_kill", "pairs_per_second", "no_fault_pairs_per_second",
                         "leader_kill_ms", "leader_exit_ms", "client_kill_ms"))
        writer.writerows(rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--topology", type=Path, help="Topology JSON for the 13-node allocation")
    parser.add_argument("--uniform-slots", type=int, choices=LOADS,
                        help="Use a known Uniform peak load instead of measuring all seven loads")
    parser.add_argument("--zipf-slots", type=int, choices=LOADS, default=960,
                        help="Peak Zipf load (default: 960, from the 10,000-lock sweep)")
    parser.add_argument("--dry-run", action="store_true", help="Generate launch plans without SSH")
    parser.add_argument("--render", nargs="+", type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    sys.path.insert(0, str(EXPERIMENTS))
    if args.render:
        work, *runs = args.render
        render(work, runs)
        return 0

    results = ROOT / "results"
    results.mkdir(exist_ok=True)
    work = Path(mkdtemp(prefix="hamu-recovery-", dir=results))
    campaign = work / "campaign"
    campaign.mkdir()
    commit = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    from cluster import Topology
    from handoff_bottlenecks import recovery_suites, run_one, setup_plotting, write_client_subset

    topology_source = args.topology or EXPERIMENTS / "topologies" / "apt13.json"
    full = Topology.load(topology_source)
    if len(full.replicas) != 3 or len(full.clients) != 10:
        parser.error("the topology must contain three replicas and ten clients")
    if full.controller_node_id not in (*full.replicas, *full.clients[:5]):
        parser.error("the controller must remain active in the five-client topology")
    topologies = {count: campaign / f"topology-{count}.json" for count in (5, 10)}
    for count, path in topologies.items():
        write_client_subset(path, topology_source, count)
    controller = full.by_id(full.controller_node_id)
    deployment = f"/tmp/lock-{commit[:12]}-recovery-{secrets.token_hex(5)}"
    command = [sys.executable, "-u", "experiments/run.py", "--remote-dir", deployment]
    if args.dry_run:
        command.append("--dry-run")
    runs, failed, peaks = set(), [], {}

    def run_suite(name, suite, hosts):
        path = campaign / f"{name}.json"
        path.write_text(json.dumps(dict(suite, name=name), indent=2) + "\n")
        args_for_suite = [*command, "--topology", str(topologies[hosts]), "--suite", str(path),
                          "--skip-deploy", "--skip-build", "--keep-going"]
        suite_runs = set()
        print(f"Running {name}", flush=True)
        if not run_one(args_for_suite, campaign / f"{name}.log", suite_runs):
            failed.append(name)
        runs.update(suite_runs)
        return next(iter(suite_runs), None)

    try:
        smoke = [*command, "--topology", str(topologies[10]), "--smoke"]
        if not run_one(smoke, campaign / "smoke.log", runs):
            failed.append("smoke")
            return 1
        templates = dict(recovery_suites(3, full.clients[4], 5))
        for workload, (hosts, _, _, _) in PEAK.items():
            requested = args.uniform_slots if workload == "uniform" else args.zipf_slots
            loads = (requested,) if requested is not None else LOADS
            template = templates[f"{workload}-none"]
            control = run_suite(f"peak-{workload}-no-fault", peak_suite(template, workload, loads), hosts)
            slots = requested
            if slots is None:
                if args.dry_run:
                    slots = 640  # Dry runs have no measured goodput for selecting a peak.
                elif control and (control / "summary.csv").exists():
                    slots = choose_peak(control, hosts)
            if slots is None:
                failed.append(f"peak-{workload}-selection")
                continue
            peaks[workload] = slots
            for kill in KILL_TIMES:
                name = f"peak-{workload}-leader-{kill}ms"
                run_suite(name, peak_suite(template, workload, (slots,), kill), hosts)

        for scenario in ("none", *SCENARIOS):
            name = f"zipf-{scenario}"
            run_suite(name, dict(templates[name], profile_leader=True), 5)

        (campaign / "peak-loads.json").write_text(json.dumps(peaks, indent=2) + "\n")
        if not args.dry_run:
            try:
                subprocess.run([setup_plotting(), str(Path(__file__).resolve()), "--render", str(work),
                                *map(str, sorted(runs))],
                               check=True)
            except (OSError, RuntimeError, subprocess.SubprocessError) as error:
                failed.append("plots")
                (campaign / "plot-error.txt").write_text(str(error) + "\n")
    finally:
        (campaign / "status.json").write_text(json.dumps({
            "source_commit": commit, "failed": failed, "peak_loads": peaks, "dry_run": args.dry_run,
            "completion_wait": "client_process_exit",
        }, indent=2) + "\n")
        archive = work.with_suffix(".tar.gz")
        with tarfile.open(archive, "w:gz") as tar:
            tar.add(campaign, arcname="campaign")
            for run in sorted(runs):
                tar.add(run, arcname=f"runs/{run.name}")
        print(f"TARBALL {archive}", flush=True)
        location = f"{full.ssh_user}@{controller.ssh_host}:{archive}"
        print(f"DOWNLOAD scp {shlex.quote(location)} .", flush=True)
    return int(bool(failed))


if __name__ == "__main__":
    sys.exit(main())
