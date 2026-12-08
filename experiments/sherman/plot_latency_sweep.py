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
RANK_ORDERS = ("sequential", "shuffled")


def latency_label(microseconds, _position):
    if microseconds >= 1000:
        return f"{microseconds / 1000:g} ms"
    return f"{microseconds:g} µs"


def read_sweep(directory):
    groups = defaultdict(list)
    counts_per_host = set()
    with (directory / "summary.csv").open(newline="") as stream:
        for row in csv.DictReader(stream):
            hosts = int(row["clients"])
            mix = int(row["update_percent"])
            load = int(row["total_outstanding"])
            backend = row["backend"]
            order = row.get("zipf_rank_order") or "sequential"
            if (int(row["preloaded_keys"]) != 10_000 or row["workload"] != "zipf" or
                backend not in STYLES or int(row["cohort_cap"]) != STYLES[backend][3] or
                hosts not in CLIENTS or mix not in MIXES or order not in RANK_ORDERS or
                load != hosts * int(row["outstanding_per_client"])):
                raise ValueError("unexpected Sherman sweep configuration")
            counts_per_host.add(int(row["operations"]) // hosts)
            groups[order, hosts, mix, backend, load].append(row)
    loads = sorted({key[-1] for key in groups})
    orders = [order for order in RANK_ORDERS if any(key[0] == order for key in groups)]
    mixes = [mix for mix in MIXES if any(key[2] == mix for key in groups)]
    expected = {(order, hosts, mix, backend, load) for order in orders for hosts in CLIENTS for mix in mixes
                for backend in STYLES for load in loads}
    repeats = {len(rows) for rows in groups.values()}
    if not loads or groups.keys() != expected or len(repeats) != 1 or len(counts_per_host) != 1:
        raise ValueError("plot requires matched Sherman sweep cases")

    points = {key: (median(float(row["operations_per_second"]) for row in rows) / 1e6,
                    median(float(row["worst_client_p99_us"]) for row in rows))
              for key, rows in groups.items()}
    return orders, mixes, loads, points, next(iter(counts_per_host)), next(iter(repeats))


def plot(directory):
    orders, mixes, loads, points, operations, repeats = read_sweep(directory)
    limits = {}
    for mix in mixes:
        xs, ys = zip(*(point for key, point in points.items() if key[2] == mix))
        limits[mix] = (max(xs) * 1.05, min(ys) / 1.15, max(ys) * 1.15)
    for order in orders:
        plot_order(directory, order, mixes, loads, points, limits, operations, repeats)


def plot_order(directory, order, mixes, loads, points, limits, operations, repeats):
    fig, axes = plt.subplots(2, len(mixes), figsize=(max(9, 4.4 * len(mixes)), 7.8),
                             sharex="col", sharey="col", squeeze=False)
    for row_index, hosts in enumerate(CLIENTS):
        for col, mix in enumerate(mixes):
            ax = axes[row_index, col]
            for backend, (label, color, marker, _) in STYLES.items():
                x, y = zip(*(points[order, hosts, mix, backend, load] for load in loads))
                ax.plot(x, y, marker=marker, markersize=5, lw=1.7, color=color, label=label)
            ax.set_title(f"{MIXES[mix]}\n{hosts} client hosts", loc="left", weight="bold", fontsize=11)
            ax.set_yscale("log")
            ax.yaxis.set_major_locator(LogLocator(base=10, subs=(1, 3)))
            ax.yaxis.set_major_formatter(FuncFormatter(latency_label))
            ax.tick_params(axis="y", labelleft=True)
            ax.grid(True, alpha=.25)

    # Use the same axes for both rank orders and both host counts.
    for mix, column in zip(mixes, axes.T):
        right, low, high = limits[mix]
        column[0].set_xlim(0, right)
        column[0].set_ylim(low, high)

    fig.suptitle("Sherman B+ tree throughput versus p99 latency",
                 x=.09, y=.978, ha="left", fontsize=19, weight="bold")
    fig.text(.09, .928, f"10,000 preloaded keys · Zipf (0.99) · {order.capitalize()} key ranks",
             fontsize=10)
    handles, labels = axes[0, 0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper left", bbox_to_anchor=(.085, .907),
               ncol=len(STYLES), frameon=False)
    fig.text(.52, .073, "Throughput (million completed tree operations/s)", ha="center")
    fig.text(.02, .46, "Worst-client end-to-end p99 latency", rotation=90, va="center")
    fig.text(.09, .025,
             f"Points follow {', '.join(map(str, loads))} outstanding operations cluster-wide. "
             f"{operations:,} operations per host per trial · {repeats} trial(s) per point.", fontsize=9)
    fig.subplots_adjust(left=.09, right=.98, top=.82, bottom=.13, wspace=.36, hspace=.35)
    suffix = "-shuffled" if order == "shuffled" else ""
    for extension in ("png", "pdf"):
        fig.savefig(directory / f"throughput-vs-latency{suffix}.{extension}", dpi=220)
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    plot(parser.parse_args().directory)
