import json
import pathlib
import subprocess
import sys
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "experiments"))
from cluster import Remote, Topology
from unittest import mock
import tempfile
from run import cases, follower_progress, process_command, run_case, validate_fixed_handoff, wait_for
from handoff_bottlenecks import protected_write_crash_suite, protected_write_suites, recovery_suites
from write_crash_audit import audit_write_crash

class TestExperiment(unittest.TestCase):
    def setUp(self):
        self.topo = Topology.load(ROOT / "experiments/topologies/apt8.json")
        self.suite = json.loads((ROOT / "experiments/suites/first.json").read_text())

    def test_smoke_does_not_send_lease_settings(self):
        suite = json.loads((ROOT / "experiments/suites/fixed-handoff-push.json").read_text())
        command = process_command(self.topo, self.topo.by_id(4), suite, {}, smoke=True)
        self.assertEqual(command[0], "./build/lock_rdma_smoke")
        self.assertFalse(any(arg.startswith("--handoff-") for arg in command))

    def test_write_crash_keeps_the_data_word_unchanged_after_the_victim(self):
        suite = protected_write_crash_suite(1, self.topo)
        validate_fixed_handoff(self.topo, suite)
        case = next(cases(suite))
        argv = {node.id: process_command(self.topo, node, suite, case) for node in self.topo.nodes}
        self.assertIn("--handoff-read-percent=0", argv[8])
        self.assertIn("--handoff-read-percent=100", argv[4])
        self.assertIn("--handoff-watch-crash-write=1", argv[3])
        self.assertNotIn("--handoff-watch-crash-write=1", argv[1])
        with self.assertRaisesRegex(ValueError, "one slot"):
            validate_fixed_handoff(self.topo, dict(suite, outstanding=[2]))

    def test_write_crash_audit_respects_clock_uncertainty(self):
        fault = {"request": 73, "position": 10, "before_post_ns": 10_000_000,
                 "kill_unix_ns": 10_010_000, "exit_unix_ns": 20_000_000}
        logs = {
            4: 'PROTECTED_READ_STARTS {"begin_ns":5000000,"end_ns":200000000,'
               '"starts":[[14,62000000,62001000]]}\n',
            5: 'PROTECTED_READ_STARTS {"begin_ns":5000000,"end_ns":200000000,'
               '"starts":[[12,60000000,60001000]]}\n',
        }
        for bounds, crash, successor in (
            ((10_005_000, 10_015_000), "uncertain", "before_read_post"),
            ((22_001_000, 22_050_000), "after_exit_observed", "before_read_post"),
            ((62_100_000, 63_000_000), "after_exit_observed", "after_read_post"),
        ):
            logs[3] = "PROTECTED_WRITE_WATCH_READY 1000000\nPROTECTED_WRITE_VISIBLE " + json.dumps(
                dict(request=73, last_not_seen_ns=bounds[0], first_seen_ns=bounds[1]))
            audit = audit_write_crash(logs, fault, 3, [4, 5], 1000)
            self.assertEqual(audit["relative_to_crash"], crash)
            self.assertEqual(audit["relative_to_successor"], successor)
            self.assertEqual(audit["first_successor"]["node"], 5)

    def test_reader_cohort_launch_and_validation(self):
        suite = json.loads((ROOT / "experiments/suites/fixed-handoff-reader-cohort.json").read_text())
        validate_fixed_handoff(self.topo, suite)
        case = next(cases(suite))
        client = process_command(self.topo, self.topo.by_id(4), suite, case)
        replica = process_command(self.topo, self.topo.by_id(1), suite, case)
        for flag in ("--handoff-read-percent=90", "--handoff-local-cohort-max=4"):
            self.assertIn(flag, client)
            self.assertNotIn(flag, replica)
        empty = dict(suite, critical_section_ops=0, handoff_read_percent=0)
        validate_fixed_handoff(self.topo, empty)
        client = process_command(self.topo, self.topo.by_id(4), empty, next(cases(empty)))
        self.assertIn("--critical-section-ops=0", client)
        self.assertIn("--handoff-read-percent=0", client)
        self.assertIn("--handoff-local-cohort-max=4", client)
        for overrides in ({"handoff_read_percent": 101}, {"handoff_local_cohort_max": True},
                          {"fixed_handoff": None}, {"critical_section_ops": 0},
                          {"handoff_read_percent": 0}, {"handoff_local_cohort_max": 17}):
            with self.assertRaises(ValueError):
                validate_fixed_handoff(self.topo, dict(suite, **overrides))

    def test_exclusive_tuning_reaches_the_correct_binary(self):
        suite = dict(self.suite, backends=["declock", "shiftlock"], critical_section_ops=0,
                     outstanding=[1], latency_sample_capacity=2000000,
                     cql_prefetch="ring", shift_retry_base_ns=0, read_atomic_depth=4)
        for backend, selected, excluded in (
            ("declock", "--cql-prefetch=ring", "--shift-retry-base-ns"),
            ("shiftlock", "--shift-retry-base-ns=0", "--cql-prefetch"),
        ):
            case = next(case for case in cases(suite) if case["backend"] == backend)
            for node_id in (1, 4):
                argv = process_command(self.topo, self.topo.by_id(node_id), suite, case)
                self.assertEqual(argv[0], "./build/lock_exclusive_bench")
                self.assertIn(selected, argv)
                self.assertIn("--read-atomic-depth=4", argv)
                self.assertFalse(any(arg.startswith(excluded) for arg in argv))
        with self.assertRaisesRegex(ValueError, "read_atomic_depth"):
            next(cases(dict(suite, read_atomic_depth=17)))

    def test_protected_write_comparison_uses_the_same_data_host(self):
        suites = dict(protected_write_suites(1))
        for ops in (0, 1):
            handoff, declock = (suites[f"{backend}-cs{ops}"] for backend in ("handoff", "declock"))
            for field in ("locks", "workers", "outstanding", "distributions", "seed",
                          "warmup_seconds", "duration_seconds", "critical_section_ops"):
                self.assertEqual(handoff[field], declock[field])

        suite = dict(suites["declock-cs1"], latency_sample_capacity=2000000)
        case = next(cases(suite))
        with tempfile.TemporaryDirectory() as output, mock.patch("run.start_node") as start:
            manifest = run_case(Remote("test-user", dry_run=True), self.topo, suite, case,
                                "/tmp/lock-test", pathlib.Path(output))
        self.assertEqual(manifest["memory_node"], self.topo.replicas[0])
        self.assertEqual(manifest["data_node"], self.topo.replicas[-1])
        self.assertEqual(manifest["nodes"], [1, 3, *self.topo.clients])
        for call in start.call_args_list:
            argv = call.args[4]
            self.assertIn("--critical-section-ops=1", argv)
            self.assertIn("--data-node=3", argv)
            peers = next(arg for arg in argv if arg.startswith("--peers="))
            self.assertNotIn(",2@", peers)

        with self.assertRaisesRegex(ValueError, "ShiftLock requires an empty"):
            next(cases(dict(suite, backends=["shiftlock"])))

    def test_one_lock_sweep_launches_sequential_write_counts(self):
        suites = dict(protected_write_suites(3, one_lock=True))
        self.assertEqual(len(suites), 8)
        for backend in ("handoff", "declock"):
            for ops in (0, 1, 2, 4):
                suite = dict(suites[f"{backend}-cs{ops}-one-lock"], latency_sample_capacity=2000000)
                validate_fixed_handoff(self.topo, suite)
                trials = list(cases(suite))
                self.assertEqual(len(trials), 3)
                for trial in trials:
                    self.assertEqual(trial["locks"], 1)
                    self.assertEqual(trial["outstanding"] * trial["workers"] * len(self.topo.clients), 80)
                    argv = process_command(self.topo, self.topo.by_id(4), suite, trial)
                    self.assertIn(f"--critical-section-ops={ops}", argv)

    def test_remote_timeout_reports_stage_and_command_output(self):
        node = self.topo.by_id(1)
        failure = subprocess.TimeoutExpired(["ssh"], 30, output=b"configure reached this step")
        with mock.patch("cluster.subprocess.run", side_effect=failure) as run:
            with self.assertRaisesRegex(
                    TimeoutError, r"ssh node 1 CMake build timed out after 30s\nconfigure"):
                Remote("test-user").command(node, "cmake", operation="CMake build")
        self.assertEqual(run.call_args.kwargs["timeout"], 30)

    def test_follower_progress_requires_post_fault_work(self):
        def trace(node, completed):
            return {"node": node, "completion_trace": {
                "start_unix_ns": 1_000_000_000, "bucket_ns": 10_000_000,
                "buckets": [100] * 100 + [completed] * 100,
            }}

        clients = [trace(4, 10), trace(5, 0)]
        result = follower_progress(clients, 2_000_000_000)
        self.assertEqual(result["completed_by_client"], {"4": 500, "5": 0})
        self.assertFalse(result["passed"])
        self.assertTrue(follower_progress([trace(4, 10), trace(5, 5)], 2_000_000_000)["passed"])

    def test_recovery_campaign_configs_and_trace_flags(self):
        suites = dict(recovery_suites(1, 8))
        self.assertEqual(len(suites), 33)
        for suite in suites.values():
            self.assertTrue(suite["wait_for_client_exit"])
            validate_fixed_handoff(self.topo, suite)
            case = next(cases(suite))
            for node in self.topo.nodes:
                args = process_command(self.topo, node, suite, case)
                self.assertEqual("--handoff-recovery-trace=1" in args, node.role == "client")
        self.assertEqual(suites["uniform-follower"]["fixed_handoff"]["follower_crash_ms"], 2000)
        invalid = suites["uniform-follower"].copy()
        invalid["fixed_handoff"] = dict(invalid["fixed_handoff"], leader_crash_ms=2000)
        with self.assertRaisesRegex(ValueError, "follower crash must run on its own"):
            validate_fixed_handoff(self.topo, invalid)

    def test_recovery_reads_logs_after_surviving_clients_exit(self):
        suite = dict(recovery_suites(1, 8))["zipf-client-then-leader"]
        survivors = set(self.topo.clients) - {8}
        exited = set()
        remote = mock.Mock(dry_run=False)

        def launch(remote, topo, suite, case, remote_dir, folder, name, smoke, start_client):
            for node_id in survivors:
                start_client(topo.by_id(node_id), ["client"])
            return {"client": {"failed": 8}, "leader": {"failed": 1, "replacement": 2}}

        def client_exit(remote, node, *args, wait_timeout=None, **kwargs):
            self.assertGreater(wait_timeout, 0)
            exited.add(node.id)

        def command(node, script, **kwargs):
            self.assertEqual(exited, survivors)
            return "ERROR end fixture after log collection" if script.startswith("cat ") else ""

        remote.command.side_effect = command
        with tempfile.TemporaryDirectory() as directory, \
                mock.patch("run.launch_trial", side_effect=launch), \
                mock.patch("run.start_node", side_effect=client_exit), \
                mock.patch("run.wait_for", side_effect=AssertionError("unexpected log poll")):
            with self.assertRaisesRegex(RuntimeError, "reported a runtime error"):
                run_case(remote, self.topo, suite, next(cases(suite)), "/tmp/lock-test", pathlib.Path(directory))
        self.assertEqual(exited, survivors)
        self.assertTrue(remote.collect.called)

    def test_ip_mapping_and_partition(self):
        self.assertEqual(len(self.topo.nodes), 8)
        self.assertEqual(self.topo.replicas, (1,2,3))
        self.assertEqual(self.topo.clients, (4,5,6,7,8))
        self.assertEqual(self.topo.controller_node_id, 4)
        self.assertEqual(self.topo.ssh_user, "tsengle")
        self.assertEqual(self.topo.by_id(8).rdma_ip, "10.10.1.8")
        self.assertIn("1@10.10.1.1", self.topo.peers_arg())

    def test_apt13_uses_management_hosts_and_private_experiment_ips(self):
        topo = Topology.load(ROOT / "experiments/topologies/apt13.json")
        self.assertEqual(topo.replicas, (1, 2, 3))
        self.assertEqual(topo.clients, tuple(range(4, 14)))
        self.assertEqual(topo.by_id(topo.controller_node_id).ssh_host, "apt158.apt.emulab.net")
        self.assertEqual(topo.peers_arg(), ",".join(f"{n}@10.10.1.{n}" for n in range(1, 14)))
        remote = Remote(topo.ssh_user, local_node_id=topo.controller_node_id)
        node = topo.by_id(13)
        with tempfile.TemporaryDirectory() as dest, mock.patch.object(Remote, "_run", return_value="") as run:
            remote.command(node, "true")
            remote.deploy(node, ROOT, "/tmp/lock-test")
            remote.collect(node, "/tmp/lock-test/node.log", pathlib.Path(dest) / "node.log")
            remote.command(topo.by_id(4), "true")
        ssh, mkdir, sync, scp, local = [call.args[0] for call in run.call_args_list]
        target = "tsengle@apt141.apt.emulab.net"
        self.assertIn(target, ssh)
        self.assertIn(target, mkdir)
        self.assertIn(f"{target}:/tmp/lock-test/", sync)
        self.assertIn(f"{target}:/tmp/lock-test/node.log", scp)
        self.assertEqual(local, ["bash", "-lc", "true"])

    def test_recovery_load_labels_follow_client_count(self):
        suites = dict(recovery_suites(1, 13, 10))
        self.assertEqual(len(suites), 33)
        self.assertEqual(suites["uniform-client"]["fixed_handoff"]["victim"], 13)
        self.assertEqual(suites["zipf-leader-load-1280"]["outstanding"], [32])

    def test_case_count(self):
        self.assertEqual(len(list(cases(self.suite))), 3 * 3 * 2 * 5 * 5)

    def test_fast_default_suite(self):
        quick = json.loads((ROOT / "experiments/suites/quick.json").read_text())
        self.assertEqual(len(list(cases(quick))), 3 * 2 * 2 * 5)
        self.assertEqual(quick["warmup_seconds"], 1)
        self.assertEqual(quick["duration_seconds"], 3)
        self.assertEqual(quick["repetitions"], 1)

    def test_five_replica_topology(self):
        other = Topology.load(ROOT / "experiments/topologies/apt8_five.json")
        self.assertEqual(other.replicas, (1,2,3,4,5))
        self.assertEqual(other.clients, (6,7,8))
        self.assertEqual(other.controller_node_id, 4)
        self.assertEqual(other.ssh_user, "tsengle")
        self.assertEqual(other.by_id(8).ssh_host, "10.10.1.8")

    def test_profile_leader_only_on_replicas(self):
        case = next(cases(self.suite))
        enhanced = dict(self.suite, profile_leader=True)
        server = process_command(self.topo, self.topo.by_id(1), enhanced, case)
        client = process_command(self.topo, self.topo.by_id(4), enhanced, case)
        self.assertIn("--profile-leader=1", server)
        self.assertNotIn("--profile-leader=1", client)

    def test_latency_capacity_only_on_clients(self):
        tuned = dict(self.suite, latency_sample_capacity=8000000)
        for backend in ("cas", "mu", "handoff"):
            case = dict(next(cases(tuned)), backend=backend)
            for node in self.topo.nodes:
                args = process_command(self.topo, node, tuned, case)
                self.assertEqual("--latency-sample-capacity=8000000" in args,
                                 node.role == "client")

    def test_mu_window_only_on_server(self):
        case = dict(next(cases(self.suite)), backend="mu")
        tuned = dict(self.suite, mu_inflight_window=256)
        leader = process_command(self.topo, self.topo.by_id(1), tuned, case)
        client = process_command(self.topo, self.topo.by_id(4), tuned, case)
        self.assertIn("--mu-inflight-window=256", leader)
        self.assertNotIn("--mu-inflight-window=256", client)
        self.assertIn("--mu-inflight-window=512",
                      process_command(self.topo, self.topo.by_id(1), self.suite, case))

    def test_handoff_window_only_on_server(self):
        case = dict(next(cases(self.suite)), backend="handoff")
        tuned = dict(self.suite, handoff_inflight_window=256)
        leader = process_command(self.topo, self.topo.by_id(1), tuned, case)
        client = process_command(self.topo, self.topo.by_id(4), tuned, case)
        self.assertIn("--handoff-inflight-window=256", leader)
        self.assertNotIn("--handoff-inflight-window=256", client)

    def test_critical_section_mode_and_lock_count(self):
        for ops in (0, 1):
            tuned = dict(self.suite, locks=1, critical_section_ops=ops)
            for backend in ("cas", "mu", "handoff"):
                case = dict(next(cases(tuned)), backend=backend)
                self.assertEqual(case["locks"], 1)
                self.assertEqual(case["critical_section_ops"], ops)
                for node in self.topo.nodes:
                    args = process_command(self.topo, node, tuned, case)
                    self.assertIn("--locks=1", args)
                    self.assertEqual(f"--critical-section-ops={ops}" in args,
                                     node.role == "client")
        self.assertEqual(next(cases(self.suite))["critical_section_ops"], 1)
        for invalid in (-1, 5, True, "0"):
            with self.assertRaises(ValueError):
                next(cases(dict(self.suite, critical_section_ops=invalid)))
        large = dict(self.suite, locks=10_000)
        for backend in ("cas", "mu", "handoff"):
            case = next(c for c in cases(large) if c["backend"] == backend)
            for node in self.topo.nodes:
                self.assertIn("--locks=10000", process_command(self.topo, node, large, case))
        for invalid in (0, 10_001):
            with self.assertRaises(ValueError):
                next(cases(dict(self.suite, locks=invalid)))

    def test_gc_only_on_handoff_and_both_roles(self):
        tuned = dict(self.suite, handoff_gc=True)
        for backend in ("cas", "mu", "handoff"):
            case = next(c for c in cases(tuned) if c["backend"] == backend)
            self.assertEqual(case["handoff_gc"], int(backend == "handoff"))
            for node in self.topo.nodes:
                args = process_command(self.topo, node, tuned, case)
                self.assertEqual("--handoff-gc=1" in args, backend == "handoff")
        self.assertEqual(next(c for c in cases(self.suite)
                              if c["backend"] == "handoff")["handoff_gc"], 0)

    def test_peer_read_only_on_handoff_clients(self):
        tuned = dict(self.suite, handoff_peer_read=True)
        for backend in ("cas", "mu", "handoff"):
            case = dict(next(cases(self.suite)), backend=backend)
            for node in self.topo.nodes:
                args = process_command(self.topo, node, tuned, case)
                self.assertEqual("--handoff-peer-read=1" in args,
                                 backend == "handoff" and node.role == "client")
        case = dict(next(cases(self.suite)), backend="handoff")
        self.assertIn("--handoff-peer-read=0", process_command(
            self.topo, self.topo.by_id(4), self.suite, case))

    def test_leader_batch_flags_only_on_replicated_servers(self):
        tuned = dict(self.suite, replication_batch=16, leader_comm_batch=32)
        for backend in ("cas", "mu", "handoff"):
            case = dict(next(cases(self.suite)), backend=backend)
            for node in self.topo.nodes:
                args = process_command(self.topo, node, tuned, case)
                expected = backend != "cas" and node.role == "replica"
                self.assertEqual("--replication-batch=16" in args, expected)
                self.assertEqual("--leader-comm-batch=32" in args, expected)

    def test_mu_lanes_stay_consistent_on_clients_and_replicas(self):
        # The transport bootstrap requires both ends of each client-leader
        # link to select the same number of QPs.
        for count in (1, 2, 4, 8):
            suite = dict(self.suite, mu_lanes=count)
            for backend in ("mu", "handoff"):
                case = dict(next(cases(self.suite)), backend=backend)
                for node in self.topo.nodes:
                    args = process_command(self.topo, node, suite, case)
                    self.assertIn(f"--mu-lanes={count}", args)

    def test_mu_lanes_forwarded_to_all_nodes(self):
        tuned = dict(self.suite, mu_lanes=4)
        for backend in ("mu", "handoff"):
            case = dict(next(cases(self.suite)), backend=backend)
            for node in self.topo.nodes:
                command = process_command(self.topo, node, tuned, case)
                self.assertIn("--mu-lanes=4", command)

    def test_multi_lanes_mixed_suite_keeps_cas_single(self):
        tuned = dict(self.suite, mu_lanes=4)
        case = dict(next(cases(self.suite)), backend="cas")
        for node in self.topo.nodes:
            command = process_command(self.topo, node, tuned, case)
            self.assertIn("--mu-lanes=1", command)
            self.assertNotIn("--mu-lanes=4", command)

    def test_command_has_ips_and_identity(self):
        case = next(cases(self.suite))
        command = process_command(self.topo, self.topo.by_id(8), self.suite, case)
        self.assertIn("--node-id=8", command)
        self.assertIn("--replicas=1,2,3", command)
        self.assertIn("--clients=4,5,6,7,8", command)
        self.assertIn("--workers=1", command)
        self.assertIn("--peers=" + self.topo.peers_arg(), command)

    def test_controller_node_runs_locally(self):
        remote = Remote("tsengle", local_node_id=4)
        local = self.topo.by_id(4)
        other = self.topo.by_id(5)
        completed = mock.Mock(returncode=0, stdout="ok", stderr="")
        with mock.patch("cluster.subprocess.run", return_value=completed) as call:
            self.assertEqual(remote.command(local, "printf ok"), "ok")
            self.assertEqual(call.call_args.args[0], ["bash", "-lc", "printf ok"])
            self.assertEqual(remote.command(other, "printf ok"), "ok")
            argv = call.call_args.args[0]
            self.assertEqual(argv[0], "ssh")
            self.assertIn("tsengle@10.10.1.5", argv)

    def test_local_deploy_never_uses_ssh(self):
        remote = Remote("tsengle", local_node_id=4)
        local = self.topo.by_id(4)
        other = self.topo.by_id(5)
        with mock.patch.object(remote, "command"), mock.patch(
                "cluster.subprocess.run",
                return_value=subprocess.CompletedProcess(["rsync"], 0, stdout="", stderr="")) as call:
            remote.deploy(local, pathlib.Path("/home/tsengle/lock"), "/tmp/lock-test")
            argv = call.call_args.args[0]
            self.assertEqual(argv[0], "rsync")
            self.assertEqual(argv[-1], "/tmp/lock-test/")
            self.assertNotIn("ssh", " ".join(argv))
            remote.deploy(other, pathlib.Path("/home/tsengle/lock"), "/tmp/lock-test")
            self.assertIn("tsengle@10.10.1.5:/tmp/lock-test/", call.call_args.args[0])

    def test_wait_for_surfaces_early_error(self):
        remote = mock.Mock()
        remote.dry_run = False
        remote.command.side_effect = lambda node, script, check=False: (
            "ERROR RDMA: ibv_reg_mr: errno=12" if node.id == 1 else "PENDING")
        with self.assertRaisesRegex(RuntimeError, "node 1: ERROR RDMA: ibv_reg_mr"):
            wait_for(remote, self.topo.nodes, "/tmp/lock-test/runs/smoke",
                     "RDMA_SMOKE_OK", 60)
        self.assertEqual(remote.command.call_count, 8)

    def test_wait_for_parallel_success(self):
        remote = mock.Mock()
        remote.dry_run = False
        remote.command.return_value = "READY"
        wait_for(remote, self.topo.nodes, "/tmp/lock-test/runs/smoke",
                 "RDMA_SMOKE_OK", 60)
        self.assertEqual(remote.command.call_count, 8)

    def test_local_log_collection_copies_directly(self):
        remote = Remote("tsengle", local_node_id=4)
        with tempfile.TemporaryDirectory() as folder:
            source = pathlib.Path(folder) / "node.log"
            destination = pathlib.Path(folder) / "archive" / "node-4.log"
            source.write_text("RESULT {}\n")
            remote.collect(self.topo.by_id(4), str(source), destination)
            self.assertEqual(destination.read_text(), "RESULT {}\n")

if __name__ == "__main__":
    unittest.main()
