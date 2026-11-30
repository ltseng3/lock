"""Sample a benchmark process and its InfiniBand port from a separate process."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import time

PORT_COUNTERS = ("port_xmit_data", "port_rcv_data", "port_xmit_packets", "port_rcv_packets")
SECOND = 1_000_000_000


def port_directory(root: Path, device: str, port: int) -> Path:
    devices = [root / device] if device else sorted(root.glob("*"))
    candidates = []
    for entry in devices:
        path = entry / "ports" / str(port)
        if (path.is_dir() and (path / "link_layer").read_text().strip() == "InfiniBand"
                and (path / "state").read_text().split(":", 1)[0].strip() == "4"
                and int((path / "lid").read_text(), 0) != 0):
            candidates.append(path)
    if len(candidates) != 1:
        raise ValueError(f"expected one active InfiniBand device on port {port}, found "
                         f"{[p.parent.parent.name for p in candidates]}; set topology device")
    return candidates[0]


def cpu_stat(path: Path) -> dict:
    raw = path.read_text()
    left, right = raw.index("("), raw.rindex(")")
    fields = raw[right + 1:].split()  # The command name can contain whitespace and parentheses.
    return {"name": raw[left + 1:right], "user": int(fields[11]),
            "system": int(fields[12]), "start_ticks": int(fields[19])}


def snapshot(proc: Path, port: Path) -> dict:
    begin_unix = time.time_ns()
    begin_mono = time.monotonic_ns()
    process = cpu_stat(proc / "stat")
    threads = {}
    for thread in sorted((proc / "task").iterdir()):
        try:
            threads[thread.name] = cpu_stat(thread / "stat")
        except FileNotFoundError:
            continue  # A thread can exit while walking the task directory.
    counters = {name: int((port / "counters" / name).read_text()) for name in PORT_COUNTERS}
    return {"begin_unix_ns": begin_unix, "end_unix_ns": time.time_ns(),
            "mono_ns": (begin_mono + time.monotonic_ns()) // 2,
            "process": process, "threads": threads, "counters": counters}


def poll(folder: Path, device: str, port_number: int, interval_ms: int, timeout: int,
         cpu: int | None, result: dict) -> None:
    if cpu is not None:
        os.sched_setaffinity(0, {cpu})
    result["cpus_allowed"] = sorted(os.sched_getaffinity(0))
    port = port_directory(Path("/sys/class/infiniband"), device, port_number)
    result["device"] = port.parent.parent.name
    result["port"] = port_number
    # Keep raw data for auditing utilization against the per-direction link rate.
    result["rate"] = (port / "rate").read_text().strip()
    stop = folder / "resource.stop"
    pid_file = folder / "pid"
    limit = time.monotonic() + timeout
    while not stop.exists() and time.monotonic() < limit:
        try:
            pid = int(pid_file.read_text())
        except (FileNotFoundError, ValueError):
            time.sleep(0.05)
            continue
        break
    else:
        raise TimeoutError("benchmark PID did not become available")
    result["pid"] = pid
    proc = Path("/proc") / str(pid)
    tick = interval_ms / 1000
    samples = result["samples"]
    while not stop.exists() and time.monotonic() < limit:
        next_poll = time.monotonic() + tick
        try:
            sample = snapshot(proc, port)
        except FileNotFoundError:
            if proc.exists():
                raise
            break
        if samples and sample["process"]["start_ticks"] != samples[0]["process"]["start_ticks"]:
            break  # A recycled PID is a different benchmark process.
        samples.append(sample)
        time.sleep(max(0, next_poll - time.monotonic()))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("--device", default="")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--interval-ms", type=int, required=True)
    parser.add_argument("--timeout", type=int, required=True)
    parser.add_argument("--cpu", type=int)
    args = parser.parse_args()
    usage = time.process_time_ns()
    result = {"samples": [], "interval_ms": args.interval_ms,
              "clock_ticks_per_second": os.sysconf("SC_CLK_TCK")}
    try:
        poll(args.folder, args.device, args.port, args.interval_ms, args.timeout, args.cpu, result)
    except (OSError, ValueError) as exc:
        result["error"] = str(exc)
    result["collector_cpu_seconds"] = (time.process_time_ns() - usage) / SECOND
    tmp = args.folder / "resource.tmp"
    tmp.write_text(json.dumps(result) + "\n")
    tmp.replace(args.folder / "resource.json")
    return int("error" in result)


if __name__ == "__main__":
    raise SystemExit(main())
