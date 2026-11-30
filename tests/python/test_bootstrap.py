import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "experiments"))

from cluster import Topology
from run import BOOTSTRAP, bootstrap_node, build_command, launch_process, rdma_memlock_kib, start_node


class TestCloudLabBootstrap(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.bin = self.root / "bin"
        self.bin.mkdir()
        self.packages = self.root / "packages"
        self.packages.mkdir()
        self.install_log = self.root / "apt.log"
        self.env = dict(os.environ, PATH=str(self.bin), MOCK_BIN=str(self.bin),
                        MOCK_PACKAGES=str(self.packages), MOCK_LOG=str(self.install_log))
        for executable in ("env", "ln", "mktemp", "rm", "rmdir"):
            (self.bin / executable).symlink_to(shutil.which(executable))
        self.script(self.bin, "id", 'printf "0\\n"')
        self.script(self.bin, "apt-cache", '[[ $1 == show && $2 == g++-10 ]]')
        self.script(self.bin, "apt-get", '''
            printf '%s\\n' "$*" >> "$MOCK_LOG"
            for package in "$@"; do
                case "$package" in
                    rsync|cmake|python3|g++-10) ln -sf "$MOCK_PACKAGES/$package" "$MOCK_BIN/$package" ;;
                    build-essential)
                        ln -sf "$MOCK_PACKAGES/make" "$MOCK_BIN/make"
                        ln -sf "$MOCK_PACKAGES/c++" "$MOCK_BIN/c++" ;;
                    util-linux) ln -sf "$MOCK_PACKAGES/prlimit" "$MOCK_BIN/prlimit" ;;
                    libibverbs-dev) printf 'verbs' > "$MOCK_BIN/verbs-installed" ;;
                esac
            done
        ''')
        for executable in ("rsync", "python3", "make", "prlimit"):
            self.script(self.packages, executable, "exit 0")
        self.script(self.packages, "cmake", 'printf "cmake version 3.16.3\\n"')
        self.script(self.packages, "c++", "exit 1")
        self.script(self.packages, "g++-10", '''
            if [[ " $* " == *" -libverbs "* ]]; then
                [[ -f "$MOCK_BIN/verbs-installed" ]]
            fi
        ''')

    def script(self, folder, name, contents):
        path = folder / name
        path.write_text("#!/bin/bash\n" + contents + "\n")
        path.chmod(0o755)

    def bootstrap(self, *args):
        return subprocess.run(["/bin/bash", str(BOOTSTRAP), *args], env=self.env,
                              capture_output=True, text=True, timeout=10)

    def test_installs_missing_dependencies_and_reuses_them(self):
        result = self.bootstrap("--build")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip(), f"CXX={self.bin}/g++-10")
        calls = self.install_log.read_text().splitlines()
        self.assertEqual(sum(line.endswith(" update") for line in calls), 1)
        self.assertEqual(len(calls), 4)
        self.assertTrue(calls[1].endswith("rsync util-linux python3 cmake build-essential"))
        self.assertTrue(calls[2].endswith("g++-10"))
        self.assertTrue(calls[3].endswith("libibverbs-dev ibverbs-providers"))
        self.install_log.unlink()
        self.assertEqual(self.bootstrap("--build").returncode, 0)
        self.assertFalse(self.install_log.exists())

    def test_runtime_only_installs_rsync_and_python(self):
        result = self.bootstrap("--runtime")
        self.assertEqual(result.returncode, 0, result.stderr)
        calls = self.install_log.read_text().splitlines()
        self.assertEqual(len(calls), 2)
        self.assertTrue(calls[-1].endswith("rsync util-linux python3"))
        self.assertFalse((self.bin / "cmake").exists())

    def test_missing_privilege_is_reported_before_apt(self):
        self.script(self.bin, "id", 'printf "1000\\n"')
        result = self.bootstrap("--build")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("noninteractive sudo", result.stderr)
        self.assertFalse(self.install_log.exists())

    def test_runner_passes_probed_compiler_to_cmake_and_checks_rdma_targets(self):
        topo = Topology.load(ROOT / "experiments/topologies/apt8.json")
        node = topo.by_id(1)
        remote = mock.Mock(dry_run=False)
        remote.command.return_value = "package output\nCXX=/opt/compilers/g++-10\n"
        compiler = bootstrap_node(remote, node, "test script", True)
        self.assertEqual(compiler, "/opt/compilers/g++-10")
        self.assertEqual(remote.command.call_args.kwargs["operation"], "dependency setup")
        command = build_command("/tmp/lock-test", compiler)
        self.assertIn("-DCMAKE_CXX_COMPILER=/opt/compilers/g++-10", command)
        for target in ("lock_client", "lock_server", "lock_rdma_smoke"):
            self.assertIn(f"test -x build/{target}", command)

    def test_memlock_scope_differs_between_benchmarks_and_sampler(self):
        topo = Topology.load(ROOT / "experiments/topologies/apt8.json")
        remote = mock.Mock()
        node = topo.by_id(1)
        start_node(remote, node, "/tmp/lock-test", "smoke", ["./build/lock_rdma_smoke"], smoke=True)
        cmd = remote.command.call_args.args[1]
        self.assertIn("ensure_rdma_memlock 131072", cmd)
        self.assertLess(cmd.index("ensure_rdma_memlock"), cmd.index("nohup"))
        launch_process(remote, node, "/tmp/lock-test", "/tmp/lock-test/runs/fault",
                       "python3 experiments/recovery_control.py", "control.log", "launcher.pid",
                       memlock_kib=rdma_memlock_kib(node))
        self.assertIn("ensure_rdma_memlock 524288", remote.command.call_args.args[1])
        launch_process(remote, node, "/tmp/lock-test", "/tmp/lock-test/runs/perf", "python3 sampler",
                       "resource.log", "resource.pid")
        self.assertNotIn("ensure_rdma_memlock", remote.command.call_args.args[1])

    def test_memlock_is_inherited_by_the_benchmark_child(self):
        script = ROOT / "experiments/rdma_memlock.sh"
        result = subprocess.run(
            ["/bin/bash", "-c", 'ulimit -Sl 1 && source "$1" && ensure_rdma_memlock 64 && '
             '/bin/bash -c "ulimit -Sl"', "test", str(script)],
            capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertGreaterEqual(int(result.stdout.strip()), 64)

    def test_low_hard_limit_targets_only_launch_shell(self):
        script = ROOT / "experiments/rdma_memlock.sh"
        mock_limits = '''
            limit_file=$2
            ulimit() {
                if [[ $# -gt 1 ]]; then return 1; fi
                if [[ -f "$limit_file" ]]; then printf '262144\\n'; else printf '65536\\n'; fi
            }
            prlimit() {
                [[ $1 == --pid && $2 == $$ && $3 == --memlock=268435456:268435456 ]] || return 1
                [[ $3 != "$failure" ]] || return 1
                printf raised > "$limit_file"
            }
            sudo() { [[ $1 == -n ]] && shift && "$@"; }
            failure=$3
            source "$1" && ensure_rdma_memlock 131072
        '''
        limit = self.root / "mock-limit"
        for failure in ("--memlock=268435456:268435456", ""):
            result = subprocess.run(["/bin/bash", "-c", mock_limits, "test", str(script), str(limit), failure],
                                    capture_output=True, text=True, timeout=10)
            if failure:
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("current soft=65536 hard=65536 KiB", result.stderr)
                self.assertFalse(limit.exists())
            else:
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(limit.read_text(), "raised")
