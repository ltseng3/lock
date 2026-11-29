#!/usr/bin/env python3
"""Run Handoff ablations or compare optimized locks on CloudLab."""
from __future__ import annotations

import argparse
import datetime as dt
import itertools
import json
from pathlib import Path
import subprocess
import sys
import tarfile
import uuid

from run import ROOT


def suites(repetitions: int):
    fixed = json.loads((ROOT / "experiments/suites/fixed-handoff-push.json").read_text())
    fixed.update(locks=1000, distributions=["uniform", "zipf_0.99"],
                 workers=[4], outstanding=[4, 16], prepared_window=64,
                 handoff_inflight_window=256, replication_batch=8,
                 critical_section_ops=0, duration_seconds=4, repetitions=repetitions)
    legacy = {key: value for key, value in fixed.items() if key != "fixed_handoff"}
    yield "report-legacy", dict(legacy, handoff_inflight_window=512, replication_batch=16)
    yield "matched-legacy", legacy
    for marker_batch in (1, 16):
        yield f"fixed-markers-{marker_batch}", dict(fixed, handoff_marker_batch=marker_batch)
    # Vary one replication setting at a time relative to fixed-markers-1.
    at_load = dict(fixed, outstanding=[16])
    yield "fixed-window-128", dict(at_load, handoff_inflight_window=128)
    yield "fixed-replication-batch-1", dict(at_load, replication_batch=1)

    for ops, marker_batch in itertools.product((0, 1), (1, 16)):
        yield f"hot-cs{ops}-markers-{marker_batch}", dict(
            fixed, locks=1, workers=[2], outstanding=[4], distributions=["uniform"],
            critical_section_ops=ops, handoff_marker_batch=marker_batch)
    for crash in (2, 5):
        yield f"zipf-history-{crash}s", dict(
            at_load, distributions=["zipf_0.99"], handoff_marker_batch=16,
            duration_seconds=6,
            fixed_handoff=dict(fixed["fixed_handoff"], leader_crash_ms=1000 * crash))



def peak_suites(repetitions: int):
    fixed = json.loads((ROOT / "experiments/suites/fixed-handoff-push.json").read_text())
    fixed.update(locks=1000, distributions=["uniform", "zipf_0.99"], workers=[4],
                 outstanding=[4, 16, 32], prepared_window=64,
                 critical_section_ops=0, duration_seconds=2, repetitions=repetitions,
                 replication_batch=16, leader_comm_batch=64)
    legacy = {key: value for key, value in fixed.items() if key != "fixed_handoff"}
    legacy.update(mu_inflight_window=512, handoff_inflight_window=512)
    for lanes in (1, 2, 4):
        common = dict(legacy, mu_lanes=lanes)
        yield f"mu-lanes-{lanes}", dict(common, backends=["mu"])
        yield f"handoff-push-lanes-{lanes}", common
        yield f"handoff-all-lanes-{lanes}", dict(common, handoff_peer_read=True, handoff_gc=True)

    # Check whether either optional legacy optimization works better alone.
    at_load = dict(legacy, mu_lanes=4, outstanding=[16])
    yield "handoff-read-lanes-4", dict(at_load, handoff_peer_read=True)
    yield "handoff-gc-lanes-4", dict(at_load, handoff_gc=True)

    fixed.update(handoff_inflight_window=256, handoff_marker_batch=16)
    for batch in (8, 16):
        yield f"fixed-publication-{batch}", dict(fixed, replication_batch=batch)
    yield "fixed-publication-16-crash", dict(
        fixed, outstanding=[16], duration_seconds=4,
        fixed_handoff=dict(fixed["fixed_handoff"], leader_crash_ms=2000))


def run_one(argv: list[str], log: Path, runs: set[Path]) -> bool:
    with log.open("w", encoding="utf-8") as output, subprocess.Popen(
        argv, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        text=True, encoding="utf-8", errors="replace",
    ) as proc:
        for line in proc.stdout:
            print(line, end="", flush=True)
            output.write(line)
            if line.startswith("SETUP output="):
                raw, _, _ = line[len("SETUP output="):].partition(" deployment=")
                path = Path(raw.strip()).resolve()
                if path.parent == (ROOT / "results").resolve():
                    runs.add(path)
        return proc.wait() == 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--topology", type=Path, default=ROOT / "experiments/topologies/apt8.json")
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--campaign", choices=("bottlenecks", "peak"), default="bottlenecks",
                        help="Choose the original bottleneck sweep or the optimized lock comparison")
    parser.add_argument("--ssh-user")
    parser.add_argument("--identity")
    parser.add_argument("--skip-setup", action="store_true",
                        help="Reuse binaries deployed from this exact commit")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    if args.repetitions < 1:
        parser.error("--repetitions must be at least one")
    command = [sys.executable, "-u", "experiments/run.py",
               "--topology", str(args.topology.resolve())]
    for option in ("ssh_user", "identity"):
        if value := getattr(args, option):
            command.extend(("--" + option.replace("_", "-"), value))
    if args.dry_run:
        command.append("--dry-run")

    stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    output = ROOT / "results" / f"handoff-{args.campaign}-{stamp}-{uuid.uuid4().hex[:8]}"
    output.mkdir(parents=True)
    bundle = output.with_suffix(".tar.gz")
    runs = set()
    failed = []
    try:
        if not args.skip_setup and not run_one([*command, "--smoke"], output / "smoke.log", runs):
            failed.append("smoke")
            return 1
        selected = peak_suites if args.campaign == "peak" else suites
        for name, suite in selected(args.repetitions):
            suite_file = output / f"{name}.json"
            suite_file.write_text(json.dumps(dict(suite, name=name), indent=2) + "\n")
            print(f"CAMPAIGN {name}", flush=True)
            argv = [*command, "--suite", str(suite_file), "--profile-leader",
                    "--skip-deploy", "--skip-build", "--keep-going"]
            if not run_one(argv, output / f"{name}.log", runs):
                failed.append(name)
    finally:
        (output / "campaign.json").write_text(
            json.dumps({"failed_suites": failed, "dry_run": args.dry_run}, indent=2) + "\n")
        with tarfile.open(bundle, "w:gz") as archive:
            archive.add(output, arcname="campaign")
            for run in sorted(runs):
                archive.add(run, arcname=f"runs/{run.name}")
        print(f"UPLOAD {bundle}", flush=True)
    return int(bool(failed))


if __name__ == "__main__":
    sys.exit(main())
