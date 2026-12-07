#!/usr/bin/env python3
"""Plot Sherman throughput against worst-client end-to-end p99."""

import argparse
from collections import defaultdict
import csv
from pathlib import Path
from statistics import median

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter, LogLocator


STYLES = {
    "native": ("Sherman native", "#264e77", "o", 0),
    "hamu": ("HaMu · cap 16", "#b24e32", "D", 16),
    "declock": ("DecLock · cap 16", "#16816c", "^", 16),
}
MIXES = {100: "100% update", 50: "50% update · 50% search",
         5: "5% update · 95% search"}
CLIENTS = (5, 10)


def latency_label(microseconds, _position):
    if microseconds >= 1000:
        return f"{microseconds / 1000:g} ms"
    return f"{microseconds:g} µs"


def plot(directory):
    groups = defaultdict(list)
    counts_per_host = set()
    with (directory / "summary.csv").open(newline="") as stream:
        for row in csv.DictReader(stream):
            hosts = int(row["clients"])
            mix = int(row["update_percent"])
            load = int(row["total_outstanding"])
            backend = row["backend"]
            if (int(row["preloaded_keys"]) != 10_000 or row["workload"] != "zipf" or
                backend not in STYLES or int(row["cohort_cap"]) != STYLES[backend][3] or
                hosts not in CLIENTS or mix not in MIXES or
                load != hosts * int(row["outstanding_per_client"])):
                raise ValueError("unexpected Sherman sweep configuration")
            counts_per_host.add(int(row["operations"]) // hosts)
            groups[hosts, mix, backend, load].append(row)
    loads = sorted({key[-1] for key in groups})
    expected = {(hosts, mix, backend, load) for hosts in CLIENTS for mix in MIXES
                for backend in STYLES for load in loads}
    repeats = {len(rows) for rows in groups.values()}
    if not loads or groups.keys() != expected or len(repeats) != 1 or len(counts_per_host) != 1:
        raise ValueError("plot requires matched Sherman sweep cases")

    fig, axes = plt.subplots(2, 3, figsize=(13.2, 7.8), sharex="col", sharey="col")
    for row_index, hosts in enumerate(CLIENTS):
        for col, (mix, title) in enumerate(MIXES.items()):
            ax = axes[row_index, col]
            for backend, (label, color, marker, _) in STYLES.items():
                points = [groups[hosts, mix, backend, load] for load in loads]
                x = [median(float(row["operations_per_second"]) for row in rows) / 1e6 for rows in points]
                y = [median(float(row["worst_client_p99_us"]) for row in rows) for rows in points]
                ax.plot(x, y, marker=marker, markersize=5, lw=1.7, color=color, label=label)
            ax.set_title(f"{title}\n{hosts} client hosts", loc="left", weight="bold", fontsize=11)
            ax.set_yscale("log")
            ax.yaxis.set_major_locator(LogLocator(base=10, subs=(1, 3)))
            ax.yaxis.set_major_formatter(FuncFormatter(latency_label))
            ax.tick_params(axis="y", labelleft=True)
            ax.grid(True, alpha=.25)

    # Finalize shared x limits after both host counts have plotted their data.
    for column in axes.T:
        rightmost = max(max(line.get_xdata()) for ax in column for line in ax.lines)
        column[0].set_xlim(0, rightmost * 1.05)

    fig.suptitle("Sherman B+ tree throughput versus p99 latency",
                 x=.09, y=.978, ha="left", fontsize=19, weight="bold")
    fig.text(.09, .928, "10,000 preloaded keys · Zipf (0.99) · Lock-free searches and leaf-locked updates",
             fontsize=10)
    handles, labels = axes[0, 0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper left", bbox_to_anchor=(.085, .907),
               ncol=len(STYLES), frameon=False)
    fig.text(.52, .073, "Throughput (million completed tree operations/s)", ha="center")
    fig.text(.02, .46, "Worst-client end-to-end p99 latency", rotation=90, va="center")
    fig.text(.09, .025,
             f"Points follow {', '.join(map(str, loads))} outstanding operations cluster-wide. "
             f"{next(iter(counts_per_host)):,} operations per host per trial · "
             f"{next(iter(repeats))} trial(s) per point.", fontsize=9)
    fig.subplots_adjust(left=.09, right=.98, top=.82, bottom=.13, wspace=.36, hspace=.35)
    for extension in ("png", "pdf"):
        fig.savefig(directory / f"throughput-vs-latency.{extension}", dpi=220)
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    plot(parser.parse_args().directory)
