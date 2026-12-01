import csv
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "experiments"))

from cluster import Remote, Topology
from handoff_bottlenecks import (
    exclusive_quick_suites, fixed_lane_suites, lane_comparison_suites, resource_suites, write_client_subset,
)
from plot_resources import collect_rows, export_replication_batches, measurement_window, resource_rates
from resource_poll import PORT_COUNTERS, SECOND, cpu_stat, port_directory
from run import cases, process_command, run_case, validate_fixed_handoff, validate_resource_modes


def sample_at(at, words, ticks):
    def stat(name, user):
        return dict(name=name, user=user, system=0, start_ticks=17)
    return dict(begin_unix_ns=at * SECOND, end_unix_ns=at * SECOND + 100,
                mono_ns=at * SECOND, counters=dict.fromkeys(PORT_COUNTERS, words),
                process=stat("lock-comm-0", ticks * 2),
                threads={"10": stat("lock-comm-0", ticks), "11": stat("lock-repl-0", ticks)})


def resource_record():
    return dict(samples=[sample_at(t, words, ticks) for t, words, ticks in
                         [(9, 0, 0), (11, 1000, 100), (13, 2000, 300), (15, 9000, 500)]],
                rate="56 Gb/sec (4X FDR)", clock_ticks_per_second=100, interval_ms=1000,
                port=1, device="mlx_test", collector_cpu_seconds=0.01)


class TestResourcePolling(unittest.TestCase):
    def test_exclusive_comparison_matches_loads_and_launches_selected_shards(self):
        topo = Topology.load(ROOT / "experiments/topologies/apt8.json")
        remote = Remote(topo.ssh_user, dry_run=True)
        for count in (3, 1):
            with self.subTest(memory_shards=count):
                variants = dict(exclusive_quick_suites(1, len(topo.clients), count))
                self.assertEqual(sum(len(list(cases(s))) for s in variants.values()), 18)
                for name, suite in variants.items():
                    expected = [20, 80, 320, 640] if name.endswith("-uniform") else [20, 80]
                    self.assertEqual([4 * len(topo.clients) * n for n in suite["outstanding"]], expected)
                self.assertNotIn("memory_shards", variants["fixed-handoff-uniform"])
                suite = dict(variants[f"declock-cql-{count}mn-uniform"], name="declock")
                case = next(cases(suite))
                with tempfile.TemporaryDirectory() as directory, patch("run.start_node") as launch:
                    result = run_case(remote, topo, suite, case, "/tmp/lock-test", Path(directory))
                selected = topo.replicas[:count]
                self.assertEqual(result["nodes"], [*selected, *topo.clients])
                self.assertEqual(result["memory_nodes"], list(selected))
                self.assertEqual(launch.call_count, count + len(topo.clients))
                for call in launch.call_args_list:
                    node, command = call.args[1], call.args[4]
                    self.assertIn(node.id, result["nodes"])
                    self.assertEqual(command[0], "./build/lock_exclusive_bench")
                    self.assertIn("--memory-nodes=" + ",".join(map(str, selected)), command)
                    self.assertIn("--workers=4", command)
                    self.assertIn("--outstanding=1", command)
                    self.assertIn("--warmup-seconds=1", command)
                    self.assertIn("--seconds=4", command)
                    peers = next(x for x in command if x.startswith("--peers="))
                    self.assertEqual("2@10.10.1.2" in peers, count == 3)
                with self.assertRaisesRegex(ValueError, "empty critical section"):
                    next(cases(dict(suite, critical_section_ops=1)))

    def test_exclusive_local_cohort_labels_and_scopes_the_setting(self):
        suites = dict(exclusive_quick_suites(1, 5, local_cohort_max=4))
        self.assertEqual(suites["declock-cql-3mn-local4-uniform"]["local_cohort_max"], 4)
        self.assertEqual(suites["shiftlock-rc-cas-3mn-local4-zipf_0.99"]["local_cohort_max"], 4)
        self.assertNotIn("local_cohort_max", suites["fixed-handoff-uniform"])

    def test_resource_modes_pair_seed_and_rotate(self):
        [(name, suite)] = resource_suites(3, 1000, None, quick=True)
        self.assertEqual(name, "fixed-publication-16")
        validate_resource_modes(suite)
        trials = list(cases(suite))
        self.assertEqual(len(trials), 18)
        self.assertEqual([c["resource_mode"] for c in trials[:9]],
                         ["off", "poll", "profile", "poll", "profile", "off", "profile", "off", "poll"])
        topo = Topology.load(ROOT / "experiments/topologies/apt8.json")
        for case in trials[:3]:
            self.assertIn("--seed=2026", process_command(topo, topo.by_id(4), suite, case))
            command = process_command(topo, topo.by_id(1), suite, case)
            self.assertEqual("--profile-leader=1" in command, case["resource_mode"] == "profile")
        with self.assertRaisesRegex(ValueError, "no other diagnostics"):
            validate_resource_modes(dict(suite, profile_leader=True))

    def test_fixed_lane_matrix_matches_total_load_and_per_lane_load(self):
        topo = Topology.load(ROOT / "experiments/topologies/apt8.json")
        for lane_count, (_, suite) in zip((1, 2, 4), fixed_lane_suites(1, 1000, None)):
            self.assertEqual(suite["mu_lanes"], lane_count)
            self.assertEqual(suite["outstanding"], sorted({16, 16 * lane_count}))
            validate_resource_modes(suite)
            validate_fixed_handoff(topo, suite)
            case = next(cases(suite))
            self.assertIn(f"--mu-lanes={lane_count}", process_command(topo, topo.by_id(5), suite, case))
            self.assertIn("--memory-mib=1024", process_command(topo, topo.by_id(1), suite, case))

    def test_lane_comparison_keeps_loads_and_marker_targets_matched(self):
        source = ROOT / "experiments/topologies/apt13.json"
        full = Topology.load(source)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "topology.json"
            write_client_subset(path, source, 5)
            subset = Topology.load(path)
        self.assertEqual(subset.clients, full.clients[:5])
        self.assertEqual(subset.nodes, full.nodes[:8])
        for topo in (subset, full):
            suites = dict(lane_comparison_suites(2, len(topo.clients), 1000, None))
            for name, suite in suites.items():
                validate_fixed_handoff(topo, suite)
                validate_resource_modes(suite)
                loads = [4 * load * len(topo.clients) for load in suite["outstanding"]]
                self.assertEqual(loads, [640] if name.endswith("-diagnostics") else [80, 320, 640, 1280])
            suite = suites["fixed-leader-markers-4l"]
            client = topo.by_id(topo.clients[0])
            self.assertIn("--handoff-release-markers=leader", process_command(topo, client, suite, next(cases(suite))))
            server = topo.by_id(topo.replicas[0])
            self.assertNotIn("--handoff-release-markers=leader", process_command(topo, server, suite, next(cases(suite))))
            bad = dict(suite, fixed_handoff=dict(suite["fixed_handoff"], release_markers="typo"))
            with self.assertRaisesRegex(ValueError, "release_markers"):
                validate_fixed_handoff(topo, bad)
            ungrouped = dict(suite, fixed_handoff=dict(suite["fixed_handoff"], frontier_coalescing=False))
            validate_fixed_handoff(topo, ungrouped)
            case = dict(next(cases(ungrouped)), handoff_epoch_us=123456789)
            server_args = process_command(topo, server, ungrouped, case)
            client_args = process_command(topo, client, ungrouped, case)
            self.assertIn("--handoff-frontier-coalescing=0", server_args)
            self.assertNotIn("--handoff-frontier-coalescing=0", client_args)
            self.assertIn("--handoff-epoch-us=123456789", server_args)
            self.assertIn("--handoff-epoch-us=123456789", client_args)

    def test_proc_stat_handles_parentheses_in_name(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "stat"
            fields = ["S"] + list(map(str, range(4, 53)))
            path.write_text("42 (a thread ) name) " + " ".join(fields))
            self.assertEqual(cpu_stat(path),
                             dict(name="a thread ) name", user=14, system=15, start_ticks=22))

    def test_port_detection_requires_unambiguous_active_infiniband(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for device, state, link in (("mlx0", 4, "InfiniBand"), ("mlx1", 1, "InfiniBand"),
                                        ("eth", 4, "Ethernet")):
                port = root / device / "ports/1"
                port.mkdir(parents=True)
                (port / "state").write_text(f"{state}: test")
                (port / "link_layer").write_text(link)
                (port / "lid").write_text("0x19")
            self.assertEqual(port_directory(root, "", 1), root / "mlx0/ports/1")
            (root / "mlx1/ports/1/state").write_text("4: ACTIVE")
            with self.assertRaisesRegex(ValueError, "set topology device"):
                port_directory(root, "", 1)
            self.assertEqual(port_directory(root, "mlx1", 1), root / "mlx1/ports/1")

    def test_only_complete_intervals_contribute_and_words_are_four_bytes(self):
        clients = [dict(measurement_start_unix_ns=9 * SECOND, measurement_seconds=6),
                   dict(measurement_start_unix_ns=10 * SECOND, measurement_seconds=5)]
        record = resource_record()
        window = measurement_window(clients)
        result, threads = resource_rates(record, window)
        self.assertEqual(result["sample_seconds"], 2)
        self.assertEqual(result["samples"], 2)
        self.assertEqual(result["cpu_cores"], 2)
        self.assertEqual(result["tx_packets_per_second"], 500)
        self.assertAlmostEqual(result["tx_gbps"], 0.000016)
        self.assertEqual([t["cpu_cores"] for t in threads], [1, 1])
        record["samples"][2]["counters"]["port_xmit_data"] = 0
        with self.assertRaisesRegex(ValueError, "counter reset"):
            resource_rates(record, window)

    def test_report_pairs_trials_and_retains_missing_measurements(self):
        with tempfile.TemporaryDirectory() as directory:
            run = Path(directory)
            (run / "suite.json").write_text(json.dumps(dict(name="mu-lanes-1", mu_lanes=1,
                                                           resource_modes=["off", "poll", "profile"])))
            (run / "topology.json").write_text(json.dumps(dict(replicas=[1], clients=[4])))
            for mode, goodput, p99 in [("off", 100, 10), ("poll", 98, 11), ("profile", 91, 12)]:
                folder = run / mode
                folder.mkdir()
                manifest = dict(name=mode, valid=True, nodes=[1, 4],
                                case=dict(resource_mode=mode, repeat=1, backend="mu", distribution="uniform",
                                          outstanding=4, workers=1),
                                summary=dict(aggregate_pairs_per_second=goodput, acquire_p99_worst_us=p99),
                                client_results=[dict(node=4, completed=490,
                                                     measurement_start_unix_ns=10 * SECOND,
                                                     measurement_seconds=5)])
                if mode == "profile":
                    manifest["leader_profile"] = [
                        "HANDOFF_PROFILE lane=1 seconds=1.0 commits=14 published_entries=16 replication_batches=2"]
                (folder / "manifest.json").write_text(json.dumps(manifest))
                if mode == "poll":
                    (folder / "resource-1.json").write_text(json.dumps(resource_record()))
            trials, nodes, threads, pairs, errors = collect_rows([run])
            self.assertEqual(len(trials), 3)
            self.assertEqual(len(nodes), 1)
            self.assertEqual(len(threads), 2)
            self.assertEqual(errors[0]["node"], 4)
            self.assertEqual(pairs[0]["outstanding"], 4)
            self.assertEqual(pairs[0]["repeat"], 1)
            self.assertEqual(pairs[0]["off_order"], 3)
            self.assertEqual(pairs[0]["mode_order"], 1)
            self.assertEqual(pairs[0]["goodput_delta_pct"], -2)
            self.assertEqual(pairs[0]["p99_delta_pct"], 10)
            export_replication_batches([run], run)
            with (run / "replication-batches.csv").open() as stream:
                [batch] = csv.DictReader(stream)
            self.assertEqual(batch["lane"], "1")
            self.assertEqual(float(batch["entries_per_publication"]), 8)
