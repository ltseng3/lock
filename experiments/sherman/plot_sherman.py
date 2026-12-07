#!/usr/bin/env python3
"""Plot median throughput and within-trial p99 from a Sherman campaign."""

import argparse
import csv
from pathlib import Path
from statistics import median

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

LABELS = {
    "native": ("Sherman native", "#a5a5a5", "xx"),
    "native-split": ("Sherman native-split", "#f4f4f4", ".."),
    "cas": ("External CAS", "#50979b", "\\\\"),
    "mu": ("Mu", "#e3abb2", "//"),
    "hamu": ("HaMu", "#1d548c", ""),
    "declock": ("DecLock (external CQL)", "#c1803d", "--"),
}
WORKLOADS = {"hot": "Single hot leaf", "uniform": "37 leaves · uniform",
             "zipf": "37 leaves · Zipf (0.99)"}


def plot(directory):
    with (directory / "summary.csv").open(newline="") as results:
        rows = list(csv.DictReader(results))
    if not rows:
        raise ValueError("no verified Sherman trials")
    caps = sorted({int(row.get("cohort_cap", 0)) for row in rows})
    for cap in caps:
        plot_cap(directory, [row for row in rows if int(row.get("cohort_cap", 0)) == cap], cap)


def plot_cap(directory, rows, cap):
    workloads = [name for name in WORKLOADS if any(row["workload"] == name for row in rows)]
    backends = [name for name in LABELS if any(row["backend"] == name for row in rows)]
    groups = {(workload, backend): [r for r in rows if (r["workload"], r["backend"]) ==
               (workload, backend)] for workload in workloads for backend in backends}
    counts = {len(group) for group in groups.values()}
    updates = {int(row["updates"]) for row in rows}
    clients = {int(row.get("clients", 2)) for row in rows}
    outstanding = {int(row.get("outstanding_per_client", 1)) for row in rows}
    if (len(counts) != 1 or 0 in counts or len(updates) != 1 or len(clients) != 1
            or len(outstanding) != 1):
        raise ValueError("plot requires matched trial, update, client, and slot counts")

    fig, axes = plt.subplots(1, 2, figsize=(12.8, 4.8))
    width = min(.75 / len(backends), .25)
    for ax, metric, scale, title, ylabel in zip(
        axes, ("updates_per_second", "update_p99_us"), (1000, 1),
        ("a) Throughput", "b) Tail latency"), ("Thousand updates/s", "Update p99 (µs)")
    ):
        for i, backend in enumerate(backends):
            groups_for_backend = [[float(row[metric]) / scale for row in groups[workload, backend]]
                                  for workload in workloads]
            middle = [median(values) for values in groups_for_backend]
            labels, color, hatch = LABELS[backend]
            positions = [j + (i - (len(backends) - 1) / 2) * width
                         for j in range(len(workloads))]
            ax.bar(positions, middle, width, label=labels, color=color, hatch=hatch,
                   edgecolor="#252525", linewidth=.7, zorder=3)
            ax.errorbar(positions, middle,
                        yerr=[[m - min(v) for m, v in zip(middle, groups_for_backend)],
                              [max(v) - m for m, v in zip(middle, groups_for_backend)]],
                        color="#252525", fmt="none", capsize=2, lw=.8, zorder=4)
            for x, y, values in zip(positions, middle, groups_for_backend):
                value = f"{y:.0f}" if scale == 1000 else f"{y:.1f}"
                ax.annotate(value, (x, max(values)), xytext=(0, 3),
                            textcoords="offset points", ha="center", fontsize=8)
        ax.set_xticks(range(len(workloads)))
        ax.set_xticklabels([WORKLOADS[name] for name in workloads])
        ax.set_ylim(bottom=0)
        ax.set_title(title, loc="left", weight="bold")
        ax.set_ylabel(ylabel)
        ax.grid(axis="y", alpha=.25)
        for side in ("top", "right"):
            ax.spines[side].set_visible(False)
        ax.margins(y=.15)
    repeat = next(iter(counts))
    fig.suptitle("Sherman performance by workload", x=.08, ha="left", weight="bold", fontsize=16)
    fig.text(.08, .87, f"{repeat} rotated trial(s) per configuration · "
                      f"{next(iter(clients))} clients × {next(iter(outstanding))} slots · "
                      f"{next(iter(updates)):,} updates per trial · External cohort cap {cap}")
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper left", bbox_to_anchor=(.075, .85),
               ncol=min(len(backends), 6), frameon=False)
    fig.text(.08, .04, "Bars show trial medians. Whiskers show the observed min–max.")
    fig.subplots_adjust(top=.72, bottom=.15, wspace=.28)
    suffix = f"-c{cap}" if cap else ""
    fig.savefig(directory / f"performance-by-workload{suffix}.png", dpi=240)
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    plot(parser.parse_args().directory)
