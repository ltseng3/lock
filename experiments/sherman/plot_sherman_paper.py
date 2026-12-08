#!/usr/bin/env python3
"""Render a compact paper figure for each Sherman sweep rank order."""

import argparse
from pathlib import Path

from plot_latency_sweep import CLIENTS, latency_label, read_sweep
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter, LogLocator, MaxNLocator


MIX_TITLES = {100: "Update-only", 50: "Update-heavy", 5: "Search-mostly"}
BACKENDS = {
    "native": ("Sherman native", "#0172b1", "o"),
    "hamu": ("HaMu", "#bc4d18", "D"),
    "declock": ("DecLock", "#017c60", "^"),
}


def plot_order(directory, order, mixes, loads, points):
    plt.rcParams.update({
        "font.size": 8,
        "axes.titlesize": 8.5,
        "axes.linewidth": 0.55,
        "axes.edgecolor": "#767d83",
        "xtick.labelsize": 7,
        "ytick.labelsize": 7,
        "pdf.fonttype": 42,
    })
    fig, axes = plt.subplots(2, len(mixes), figsize=(7.0, 3.2), sharex="col", sharey=True, squeeze=False)
    fig.subplots_adjust(left=0.115, right=0.953, top=0.80, bottom=0.16, wspace=0.16, hspace=0.18)

    for col, mix in enumerate(mixes):
        max_throughput = max(x for (_, _, m, _, _), (x, _) in points.items() if m == mix)
        axes[0, col].set_title(MIX_TITLES[mix], pad=4, weight="bold")
        axes[0, col].set_xlim(0, max_throughput * 1.06)
        axes[0, col].xaxis.set_major_locator(MaxNLocator(nbins=4, min_n_ticks=3))
        for row, hosts in enumerate(CLIENTS):
            ax = axes[row, col]
            for backend, (label, color, marker) in BACKENDS.items():
                x, y = zip(*(points[order, hosts, mix, backend, load] for load in loads))
                ax.plot(x, y, color=color, marker=marker, markersize=3.4, linewidth=1.05, label=label)
            ax.set_axisbelow(True)
            ax.grid(color="#e1e5e8", linewidth=0.55)
            ax.tick_params(which="major", length=2.5, width=0.55, color="#767d83", pad=2.5)
            ax.tick_params(which="minor", length=0)
            if col:
                ax.tick_params(axis="y", left=False)

    p99_values = [p99 for _, p99 in points.values()]
    yaxis = axes[0, 0]
    yaxis.set_yscale("log")
    yaxis.set_ylim(min(p99_values) / 1.23, max(p99_values) * 1.23)
    yaxis.yaxis.set_major_locator(LogLocator(base=10, subs=(1, 3)))
    yaxis.yaxis.set_major_formatter(FuncFormatter(latency_label))

    for row, hosts in enumerate(CLIENTS):
        box = axes[row, -1].get_position()
        fig.text(0.978, (box.y0 + box.y1) / 2, f"{hosts} clients",
                 rotation=-90, ha="center", va="center", weight="bold")
    fig.text(0.024, 0.48, "Worst-client p99", rotation=90, ha="center", va="center")
    fig.text(0.534, 0.035, "Throughput (M ops/s)", ha="center", va="bottom")
    handles, labels = axes[0, 0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper center", bbox_to_anchor=(0.534, 0.985),
               ncol=len(BACKENDS), frameon=False, handlelength=1.8)
    for extension in ("pdf", "png"):
        fig.savefig(directory / f"sherman-{order}-paper.{extension}", dpi=300)
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path, help="Sherman results directory containing summary.csv")
    args = parser.parse_args()
    orders, mixes, loads, points, _, _ = read_sweep(args.directory)
    for order in orders:
        plot_order(args.directory, order, mixes, loads, points)


if __name__ == "__main__":
    main()
