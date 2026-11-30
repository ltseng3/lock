#!/usr/bin/env python3
"""Plot fixed-deadline Handoff recovery runs and export per-trial metrics."""
from __future__ import annotations

import argparse
import csv
from dataclasses import dataclass
import json
from pathlib import Path
from statistics import median

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np


SCENARIOS = ("none", "client", "follower", "leader", "client-then-leader",
             "leader-then-client", "overlap")
LABELS = {
    "none": "No fault", "client": "Client", "follower": "Follower", "leader": "Leader",
    "client-then-leader": "Client then leader", "leader-then-client": "Leader then client",
    "overlap": "Overlapping crashes",
}
COLORS = {"client": "#d97706", "follower": "#64748b", "leader": "#b91c1c"}


@dataclass
class Trial:
    suite: dict
    manifest: dict
    offered_clients: int

    @property
    def outstanding(self):
        case = self.manifest["case"]
        return case["workers"] * case["outstanding"] * self.offered_clients

    @property
    def study(self):
        return self.suite["recovery_study"]

    @property
    def events(self):
        return {kind: event["kill_unix_ns"]
                for kind, event in self.manifest.get("injection", {}).items()
                if "kill_unix_ns" in event}

    @property
    def traces(self):
        return [c["completion_trace"] for c in self.manifest.get("client_results", [])
                if "completion_trace" in c]

    @property
    def anchor(self):
        if self.events:
            return min(self.events.values())
        return int(median(t["start_unix_ns"] for t in self.traces)) + 1_000_000_000

    def series(self, seconds):
        """Map bucket midpoints to a common 10 ms grid; missing samples stay missing."""
        rates = []
        for trace in self.traces:
            width = trace["bucket_ns"] / 1e9
            start = (trace["start_unix_ns"] - self.anchor) / 1e9
            centers = start + (np.arange(len(trace["buckets"])) + 0.5) * width
            samples = np.asarray(trace["buckets"]) / width
            rates.append(np.interp(seconds, centers, samples, left=np.nan, right=np.nan))
        return np.mean(rates, axis=0)

    def window_rates(self):
        span = (max(self.events.values()) - self.anchor) / 1e9 if self.events else 0
        pre = median(self.series(np.arange(-0.40, -0.15, 0.01)))
        post = median(self.series(span + np.arange(0.30, 0.66, 0.01)))
        return (float(pre) if np.isfinite(pre) else None,
                float(post) if np.isfinite(post) else None)


def load_trials(runs):
    for run in sorted(runs):
        suite = json.loads((run / "suite.json").read_text())
        if "recovery_study" in suite:
            topology = json.loads((run / "topology.json").read_text())
            for path in sorted(run.glob("*/manifest.json")):
                yield Trial(suite, json.loads(path.read_text()), len(topology["clients"]))


def export_trials(trials, output):
    rows = []
    for t in trials:
        m = t.manifest
        fixed = t.suite["fixed_handoff"]
        recovery = m.get("recovery", {})
        summary = m.get("summary", {})
        events = m.get("injection", {})
        pre, post = t.window_rates() if m["valid"] and t.traces else (None, None)
        rows.append({
            "suite": t.suite["name"], **t.study, "trial": m["name"], "valid": m["valid"],
            "error": m.get("error"), "repeat": m["case"].get("repeat", 0),
            "offered_outstanding": t.outstanding,
            "surviving_clients": len(m.get("client_results", [])),
            "lease_ms": fixed["lease_us"] / 1000, "leader_crash_ms": fixed.get("leader_crash_ms"),
            "replication_batch": t.suite["replication_batch"],
            "goodput_ops_s": summary.get("aggregate_pairs_per_second"),
            "worst_client_p99_us": summary.get("acquire_p99_worst_us"),
            "pre_fault_ops_s_per_survivor": pre, "post_fault_ops_s_per_survivor": post,
            "leader_kill_unix_ns": t.events.get("leader"),
            "leader_exit_unix_ns": events.get("leader", {}).get("exit_unix_ns"),
            "client_kill_unix_ns": t.events.get("client"), "follower_kill_unix_ns": t.events.get("follower"),
            "leader_exit_wait_ns": events.get("leader", {}).get("leader_exit_wait_ns"),
            **{key: recovery.get(key) for key in (
                "recovered", "expired", "prefix_ns", "marker_merge_ns", "quiesce_wait_ns",
                "marker_copy_ns", "total_ns", "completed_after_promotion", "max_client_promotion_gap_ns")},
        })
    if rows:
        with (output / "trials.csv").open("w", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)


def save(fig, path):
    fig.savefig(path, bbox_inches="tight")
    plt.close(fig)


def plot_traces(trials, output):
    timeline = np.arange(-0.40, 0.91, 0.01)
    for workload in ("uniform", "zipf", "hot-write"):
        subset = [t for t in trials if t.study["group"] == "scenarios" and
                  t.study["workload"] == workload and t.traces]
        groups = {s: [t for t in subset if t.study["scenario"] == s] for s in SCENARIOS[1:]}
        if not any(groups.values()):
            continue
        fig, axes = plt.subplots(3, 2, figsize=(10, 7.9), sharex=True, sharey=True)
        control = [t for t in subset if t.study["scenario"] == "none"]
        rates = [rate for t in control if (rate := t.window_rates()[0]) is not None]
        ref = median(rates) if rates else None
        with (output / f"{workload}-throughput.csv").open("w", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow(("scenario", "trial", "ms_from_first_kill", "ops_s_per_survivor"))
            for ax, (scenario, group) in zip(axes.flat, groups.items()):
                ax.set_title(LABELS[scenario], fontsize=11)
                if not group:
                    ax.text(.5, .5, "No valid trace", ha="center", transform=ax.transAxes)
                    continue
                group.sort(key=lambda t: t.manifest["summary"]["aggregate_pairs_per_second"])
                t = group[len(group) // 2]
                values = t.series(timeline)
                writer.writerows((scenario, t.manifest["name"], round(seconds * 1000), rate)
                                 for seconds, rate in zip(timeline, values))
                ax.plot(timeline * 1000, values / 1e3, color="#145b87", lw=1.4)
                if ref is not None:
                    ax.axhline(ref / 1e3, color="#9ca3af", linestyle="--", lw=1)
                for i, (kind, event) in enumerate(sorted(t.events.items(), key=lambda item: item[1])):
                    x = (event - t.anchor) / 1e6
                    ax.axvline(x, color=COLORS[kind], alpha=.8, lw=1)
                    ax.annotate(kind, (x, .99 - i * .14), xycoords=ax.get_xaxis_transform(),
                                xytext=(3, -1), textcoords="offset points", color=COLORS[kind],
                                va="top", fontsize=8)
                ax.grid(axis="y", alpha=.18)
                ax.set_ylim(bottom=0)
        fig.suptitle(f"{workload} recovery throughput", fontsize=15)
        fig.text(.5, .013, "Time from first SIGKILL (ms, approximately aligned across hosts)", ha="center")
        fig.text(.013, .5, "Goodput per surviving client (kops/s, 10 ms bins)", va="center", rotation=90)
        fig.text(.5, .925, "Median-goodput trial per panel · dashed line = no-fault baseline",
                 ha="center", fontsize=9, color="#475569")
        fig.tight_layout(rect=(.033, .034, 1, .91))
        save(fig, output / f"{workload}-throughput.svg")


def plot_history(trials, output):
    subset = [t.manifest["recovery"] for t in trials if t.study["workload"] == "zipf" and
              t.study["scenario"] == "leader" and
              t.study["group"] in ("scenarios", "history") and t.manifest.get("recovery")]
    if not subset:
        return
    fig, axes = plt.subplots(1, 2, figsize=(10, 3.8), sharex=True)
    for ax, metrics in zip(axes, (
        (("marker_merge_ns", "Marker merge"), ("marker_copy_ns", "Marker copy"),
         ("quiesce_wait_ns", "Quiescence wait"), ("prefix_ns", "Prefix recovery")),
        (("total_ns", "Server recovery"), ("max_client_promotion_gap_ns", "Worst client gap")),
    )):
        for key, name in metrics:
            points = [(r["recovered"] / 1e6, r[key] / 1e6) for r in subset if key in r]
            if points:
                ax.scatter(*zip(*points), label=name, s=26, alpha=.85)
        ax.set(xlabel="Recovered entries (millions)", ylabel="Time (ms)", ylim=(0, None))
        ax.legend(fontsize=8)
        ax.grid(alpha=.2)
    fig.suptitle("Recovery cost by log length · Zipf, leader crash")
    fig.tight_layout()
    save(fig, output / "recovery-history.svg")


def plot_parameters(trials, output):
    axes_settings = (
        ("lease", "Lease length (ms)", lambda t: t.suite["fixed_handoff"]["lease_us"] / 1000,
         ("client", "leader")),
        ("load", "Outstanding requests", lambda t: t.outstanding,
         ("none", "leader")),
        ("publication", "Records per publication", lambda t: t.suite["replication_batch"],
         ("none", "leader")),
    )
    fig, axes = plt.subplots(3, 3, figsize=(11, 8.0), squeeze=False)
    for column, (group, label, x_of, scenarios) in enumerate(axes_settings):
        for scenario in scenarios:
            buckets = {}
            for t in trials:
                if (t.study["workload"] == "zipf" and t.study["scenario"] == scenario and
                    t.study["group"] in (group, "scenarios")):
                    buckets.setdefault(x_of(t), []).append(t.manifest["summary"])
            if not buckets:
                continue
            x = sorted(buckets)
            for row, field, scale in ((0, "aggregate_pairs_per_second", 1e6),
                                      (1, "acquire_p99_worst_us", 1)):
                values = [[s[field] / scale for s in buckets[k]] for k in x]
                ax = axes[row, column]
                means = [median(v) for v in values]
                ax.errorbar(x, means, yerr=[[m - min(v) for m, v in zip(means, values)],
                                           [max(v) - m for m, v in zip(means, values)]],
                            marker="o", capsize=3, label=LABELS[scenario])
        recovery_points = {}
        for t in trials:
            recovery = t.manifest.get("recovery")
            if (recovery and t.study["workload"] == "zipf" and
                t.study["scenario"] == "leader" and t.study["group"] in (group, "scenarios")):
                recovery_points.setdefault(x_of(t), []).append(recovery)
        for field, name in (("total_ns", "Server recovery"),
                            ("max_client_promotion_gap_ns", "Worst client gap")):
            points = [(x, r[field] / 1e6) for x, records in recovery_points.items()
                      for r in records if field in r]
            if points:
                axes[2, column].scatter(*zip(*points), label=name, s=23, alpha=.8)
        for row in range(3):
            ax = axes[row, column]
            ax.grid(alpha=.18)
            if ax.get_legend_handles_labels()[0]:
                ax.legend(fontsize=8)
        axes[2, column].set_xlabel(label)
    axes[0, 0].set_ylabel("Goodput (Mops/s)")
    axes[1, 0].set_ylabel("Worst-client acquire p99 (µs)")
    axes[2, 0].set_ylabel("Leader crash time (ms)")
    fig.suptitle("Fixed-deadline Handoff parameter sweeps")
    fig.tight_layout()
    save(fig, output / "recovery-parameters.svg")


def render(runs, output):
    trials = list(load_trials(runs))
    if not trials:
        return
    output.mkdir(parents=True, exist_ok=True)
    export_trials(trials, output)
    valid = [t for t in trials if t.manifest["valid"]]
    if valid:
        plot_traces(valid, output)
        plot_history(valid, output)
        plot_parameters(valid, output)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runs", nargs="+", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    render(args.runs, args.output)


if __name__ == "__main__":
    main()
