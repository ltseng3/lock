"""Export and plot steady-state resource use and paired diagnostics overhead."""
from __future__ import annotations

import argparse
import csv
import json
from pathlib import Path
from statistics import median

from resource_poll import PORT_COUNTERS, SECOND

MARGIN_NS = 100_000_000
GOODPUT = "aggregate_pairs_per_second"
P99 = "acquire_p99_worst_us"


def measurement_window(clients: list[dict]) -> tuple[int, int]:
    starts = [r["measurement_start_unix_ns"] for r in clients]
    ends = [start + r["measurement_seconds"] * SECOND for r, start in zip(clients, starts)]
    return max(starts) + MARGIN_NS, min(ends) - MARGIN_NS


def cpu_cores(a, b, ticks, seconds) -> float:
    if a["start_ticks"] != b["start_ticks"]:
        raise ValueError("process or thread identity changed")
    deltas = [b[k] - a[k] for k in ("user", "system")]
    if min(deltas) < 0:
        raise ValueError("CPU-time counter decreased")
    return sum(deltas) / ticks / seconds


def resource_rates(record: dict, window: tuple[int, int]) -> tuple[dict, list[dict]]:
    """Use the first and last full snapshot in the common steady-state window."""
    if error := record.get("error"):
        raise ValueError(error)
    samples = [s for s in record["samples"]
               if window[0] <= s["begin_unix_ns"] <= s["end_unix_ns"] <= window[1]]
    if len(samples) < 2:
        raise ValueError("fewer than two snapshots in the common steady-state window")
    a, b = samples[0], samples[-1]
    elapsed = b["mono_ns"] - a["mono_ns"]
    wall = b["begin_unix_ns"] - a["begin_unix_ns"]
    if elapsed <= 0 or abs(wall - elapsed) > MARGIN_NS:
        raise ValueError("clock changed during resource sampling")
    seconds = elapsed / SECOND
    if any(later["counters"][k] < earlier["counters"][k]
           for earlier, later in zip(samples, samples[1:]) for k in PORT_COUNTERS):
        raise ValueError("InfiniBand port counter reset")
    deltas = [b["counters"][k] - a["counters"][k] for k in PORT_COUNTERS]
    rate, units, *_ = record["rate"].split()
    if units != "Gb/sec" or float(rate) <= 0:
        raise ValueError(f"unrecognized InfiniBand port rate: {record['rate']}")
    rate = float(rate)
    tx, rx = (4 * words * 8 / seconds / SECOND for words in deltas[:2])
    if tx > rate * 1.05 or rx > rate * 1.05:
        raise ValueError("InfiniBand counter rate exceeds negotiated line rate")
    ticks = record["clock_ticks_per_second"]
    threads = [{"tid": tid, "thread": b["threads"][tid]["name"],
                "cpu_cores": cpu_cores(a["threads"][tid], b["threads"][tid], ticks, seconds)}
               for tid in sorted(a["threads"].keys() & b["threads"].keys(), key=int)]
    return {"samples": len(samples), "sample_seconds": seconds,
            "start_unix_ns": a["begin_unix_ns"], "end_unix_ns": b["end_unix_ns"],
            "interval_ms": record["interval_ms"],
            "cpu_cores": cpu_cores(a["process"], b["process"], ticks, seconds),
            "ib_device": record["device"], "ib_port": record["port"], "link_gbps": rate,
            "tx_gbps": tx, "rx_gbps": rx, "tx_pct": 100 * tx / rate, "rx_pct": 100 * rx / rate,
            "tx_packets_per_second": deltas[2] / seconds, "rx_packets_per_second": deltas[3] / seconds,
            "collector_cpu_seconds": record["collector_cpu_seconds"]}, threads


def percent_change(value: float, baseline: float) -> float | None:
    return 100 * (value - baseline) / baseline if baseline else None


def write_csv(path: Path, rows: list[dict], fields: tuple[str, ...]) -> None:
    with path.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


COMMON = ("suite", "backend", "lanes", "distribution", "outstanding", "workers_per_client",
          "outstanding_per_worker", "repeat")
PERF = ("valid", "error", "trial", "order", "resource_mode", GOODPUT, P99)
RESOURCE = ("trial", "node", "role", "samples", "sample_seconds", "start_unix_ns", "end_unix_ns",
            "interval_ms", "cpu_cores", "cpu_us_per_pair_estimate", "comm_cores", "repl_cores",
            "ib_device", "ib_port", "link_gbps", "tx_gbps", "rx_gbps", "tx_pct", "rx_pct",
            "tx_packets_per_second", "rx_packets_per_second", "collector_cpu_seconds")
PAIRED = ("status", "mode", "off_trial", "mode_trial", "off_order", "mode_order",
          "off_goodput", "mode_goodput", "goodput_delta_pct", "off_p99_us", "mode_p99_us", "p99_delta_pct")


def collect_rows(runs):
    trials, resources, threads, pairs, errors = [], [], [], [], []
    for run in sorted(runs):
        suite = json.loads((run / "suite.json").read_text())
        if "resource_modes" not in suite:
            continue
        topo = json.loads((run / "topology.json").read_text())
        leader = topo["replicas"][0]
        groups = {}
        for path in sorted(run.glob("*/manifest.json")):
            m = json.loads(path.read_text())
            c = m["case"]
            mode = c["resource_mode"]
            repeat = c["repeat"]
            modes = suite["resource_modes"]
            order = (modes.index(mode) - repeat) % len(modes) + 1
            common = dict(suite=suite["name"], backend=c["backend"], lanes=suite.get("mu_lanes", 1),
                          distribution=c["distribution"], repeat=repeat, workers_per_client=c["workers"],
                          outstanding_per_worker=c["outstanding"],
                          outstanding=c["outstanding"] * c["workers"] * len(topo["clients"]))
            summary = m.get("summary", {})
            trial = dict(common, trial=m["name"], order=order, resource_mode=mode, valid=m["valid"],
                         error=m.get("error"), **{k: summary.get(k) for k in (GOODPUT, P99)})
            trials.append(trial)
            groups.setdefault(tuple(common[k] for k in COMMON), {})[mode] = trial
            if mode != "poll" or not m["valid"]:
                continue
            clients = {r["node"]: r for r in m["client_results"]}
            window = measurement_window(m["client_results"])
            for node in m["nodes"]:
                role = "leader" if node == leader else "client" if node in clients else "follower"
                identity = dict(common, trial=m["name"], node=node, role=role)
                try:
                    if error := m.get("resource_errors", {}).get(str(node)):
                        raise ValueError(error)
                    data = json.loads(path.with_name(f"resource-{node}.json").read_text())
                    result, per_thread = resource_rates(data, window)
                    pairs_per_second = (clients[node]["completed"] / clients[node]["measurement_seconds"]
                                        if node in clients else summary[GOODPUT])
                    worker_cores = {}
                    for worker, label in (("comm", "comm_cores"), ("repl", "repl_cores")):
                        workers = [t["cpu_cores"] for t in per_thread if t["thread"].startswith(f"lock-{worker}-")]
                        if role == "leader" and len(workers) != common["lanes"]:
                            raise ValueError(f"expected {common['lanes']} leader {worker} threads, got {len(workers)}")
                        worker_cores[label] = sum(workers) if workers else None
                    resources.append(dict(identity, **result, **worker_cores,
                                          cpu_us_per_pair_estimate=result["cpu_cores"] * 1e6 / pairs_per_second))
                    threads.extend(dict(identity, **t) for t in per_thread)
                except (OSError, ValueError, KeyError) as exc:
                    errors.append(dict(identity, error=str(exc)))
        for key, arms in groups.items():
            for mode in (mode for mode in modes if mode != "off" and "off" in modes):
                off, on = arms.get("off", {}), arms.get(mode, {})
                paired = bool(off.get("valid") and on.get("valid"))
                pairs.append(dict(zip(COMMON, key), mode=mode, status="paired" if paired else "incomplete",
                                  off_trial=off.get("trial"), mode_trial=on.get("trial"),
                                  off_order=off.get("order"), mode_order=on.get("order"),
                                  off_goodput=off.get(GOODPUT), mode_goodput=on.get(GOODPUT),
                                  off_p99_us=off.get(P99), mode_p99_us=on.get(P99),
                                  goodput_delta_pct=percent_change(on[GOODPUT], off[GOODPUT]) if paired else None,
                                  p99_delta_pct=percent_change(on[P99], off[P99]) if paired else None))
    return trials, resources, threads, pairs, errors


def export_replication_batches(runs, output):
    rows = []
    for run in sorted(runs):
        suite = json.loads((run / "suite.json").read_text())
        if "resource_modes" not in suite:
            continue
        topo = json.loads((run / "topology.json").read_text())
        for path in sorted(run.glob("*/manifest.json")):
            manifest = json.loads(path.read_text())
            case = manifest["case"]
            if not manifest["valid"] or case.get("resource_mode") != "profile":
                continue
            for line in manifest.get("leader_profile", []):
                fields = dict(item.split("=", 1) for item in line.split()[1:])
                if "published_entries" not in fields or not int(fields["replication_batches"]):
                    continue
                entries, batches = int(fields["published_entries"]), int(fields["replication_batches"])
                rows.append(dict(suite=suite["name"], trial=manifest["name"], lane=int(fields["lane"]),
                                 distribution=case["distribution"], repeat=case["repeat"],
                                 outstanding=case["workers"] * case["outstanding"] * len(topo["clients"]),
                                 seconds=float(fields["seconds"]), entries=entries, batches=batches,
                                 entries_per_publication=entries / batches))
    if rows:
        write_csv(output / "replication-batches.csv", rows,
                  ("suite", "trial", "lane", "distribution", "repeat", "outstanding",
                   "seconds", "entries", "batches", "entries_per_publication"))


def plot(trials, resources, pairs, errors, output):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import numpy as np

    distributions = sorted({r["distribution"] for r in trials})
    incomplete_clients = {r["trial"] for r in errors if r["role"] == "client"}
    for dist in distributions:
        baseline = [r for r in trials if r["distribution"] == dist and r["resource_mode"] == "off" and r["valid"]]
        if baseline:
            fig, ax = plt.subplots(figsize=(7, 4))
            for suite in sorted({r["suite"] for r in baseline}):
                rows = [r for r in baseline if r["suite"] == suite]
                loads = sorted({r["outstanding"] for r in rows})
                x = [median(r[GOODPUT] for r in rows if r["outstanding"] == load) / 1e6 for load in loads]
                y = [median(r[P99] for r in rows if r["outstanding"] == load) for load in loads]
                ax.plot(x, y, "o-", label=suite)
            ax.set(xlabel="Goodput (million pairs/s)", ylabel="Worst-client acquisition p99 (µs)",
                   yscale="log", title=f"{dist} workload · diagnostics off")
            ax.grid(alpha=.2)
            ax.legend(fontsize=8)
            fig.tight_layout()
            fig.savefig(output / f"goodput-latency-{dist}.svg")
            plt.close(fig)

        leaders = [r for r in resources if r["distribution"] == dist and r["role"] == "leader"]
        if leaders:
            suites = sorted({r["suite"] for r in leaders})
            loads = sorted({r["outstanding"] for r in leaders})
            clients = {}
            for r in resources:
                if (r["role"] == "client" and r["distribution"] == dist and
                        r["trial"] not in incomplete_clients):
                    clients.setdefault(r["trial"], []).append(r)
            metrics = (("comm_cores", "Leader communication cores", False),
                       ("tx_pct", "Leader TX (%)", False), ("tx_pct", "Busiest client TX (%)", True),
                       ("repl_cores", "Leader replication cores", False),
                       ("rx_pct", "Leader RX (%)", False), ("rx_pct", "Busiest client RX (%)", True))
            fig, axes = plt.subplots(2, 3, figsize=(13, max(5, len(suites) * 1.05)), constrained_layout=True)
            for ax, (field, title, client) in zip(axes.flat, metrics):
                cells = np.full((len(suites), len(loads)), np.nan)
                for i, suite in enumerate(suites):
                    for j, load in enumerate(loads):
                        rows = [r for r in leaders if r["suite"] == suite and r["outstanding"] == load]
                        values = ([max(c[field] for c in clients[r["trial"]])
                                   for r in rows if r["trial"] in clients] if client else [r[field] for r in rows])
                        if values:
                            cells[i, j] = median(values)
                            ax.text(j, i, f"{cells[i, j]:.1f}", ha="center", va="center",
                                    bbox=dict(facecolor="white", alpha=.85, linewidth=0, pad=1))
                ax.imshow(cells, aspect="auto", cmap="Blues", vmin=0,
                          vmax=100 if field.endswith("_pct") else max(r["lanes"] for r in leaders))
                ax.set(xticks=range(len(loads)), xticklabels=loads, yticks=range(len(suites)),
                       yticklabels=suites, xlabel="Outstanding requests", title=title)
            fig.suptitle(f"Resource use · {dist} · medians; TX and RX as % of link rate")
            fig.savefig(output / f"resource-utilization-{dist}.svg")
            plt.close(fig)

    selected = [r for r in pairs if r["status"] == "paired"]
    if selected:
        labels = sorted({(r["suite"], r["mode"]) for r in selected})
        fig, axes = plt.subplots(1, 2, figsize=(10, max(4, len(labels) * .38)), sharey=True)
        for ax, (key, title) in zip(axes, (("goodput_delta_pct", "Goodput"), ("p99_delta_pct", "Acquisition p99"))):
            for row, (suite, mode) in enumerate(labels):
                values = [r[key] for r in selected if r["suite"] == suite and r["mode"] == mode and r[key] is not None]
                if values:
                    ax.scatter(values, [row] * len(values), s=13, alpha=.48)
                    ax.plot(median(values), row, marker="D", color="#9b3540", markersize=5)
            ax.axvline(0, color="black", linewidth=.8)
            ax.set(xlabel="Change from matched off trial (%)", title=title, yticks=range(len(labels)),
                   yticklabels=[f"{s} / {m}" for s, m in labels])
            ax.grid(axis="x", alpha=.2)
        fig.suptitle("Diagnostics overhead across tested loads and workloads")
        fig.tight_layout()
        fig.savefig(output / "diagnostics-overhead.svg")
        plt.close(fig)


def render(runs, output: Path) -> bool:
    output.mkdir(parents=True, exist_ok=True)
    trials, resources, threads, pairs, errors = collect_rows(runs)
    write_csv(output / "resource-trials.csv", trials, COMMON + PERF)
    write_csv(output / "node-resources.csv", resources, COMMON + RESOURCE)
    write_csv(output / "thread-resources.csv", threads, COMMON + ("trial", "node", "role", "tid", "thread", "cpu_cores"))
    write_csv(output / "diagnostics-overhead.csv", pairs, COMMON + PAIRED)
    write_csv(output / "resource-errors.csv", errors, COMMON + ("trial", "node", "role", "error"))
    export_replication_batches(runs, output)
    plot(trials, resources, pairs, errors, output)
    return bool(trials) and not errors


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runs", nargs="+", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if render(args.runs, args.output):
        return 0
    print("RESOURCE_INCOMPLETE see plots/resource-errors.csv", flush=True)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
