import pathlib
import signal
import subprocess
import sys
import tempfile
import time
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "experiments"))
from recovery_control import ClientCrashControl, FollowerCrashControl, RecoveryControl


class TestRecoveryControl(unittest.TestCase):
    def test_preconnected_crash_and_promotion(self):
        # Real local TCP and child processes; no RDMA/SSH required.
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            processes = []
            with RecoveryControl("127.0.0.1", (1, 2, 3), 250, 10) as control:
                try:
                    for node in (1, 2, 3):
                        folder = root / str(node)
                        folder.mkdir()
                        if node == 1:
                            # Wait for both standby handlers to be installed.
                            code = (
                                "import pathlib,time\n"
                                f"p=pathlib.Path({str(root)!r})\n"
                                "while not all((p/str(n)/'armed').exists() for n in (2,3)): time.sleep(.001)\n"
                                "print('HANDOFF_SERVICE_STARTED',flush=True)\n"
                                "while True: time.sleep(1)\n"
                            )
                        else:
                            code = (
                                "import pathlib,signal,time\n"
                                f"p=pathlib.Path({str(folder)!r})\n"
                                f"old=pathlib.Path({str(root / '1' / 'pid')!r})\n"
                                "def promote(*args):\n"
                                "    # Controller may only promote after child exit.\n"
                                "    import os\n"
                                "    if old.exists():\n"
                                "        try: os.kill(int(old.read_text()),0)\n"
                                "        except ProcessLookupError: pass\n"
                                "        else: raise RuntimeError('old leader still alive')\n"
                                "    (p/'promoted').touch()\n"
                                "    raise SystemExit(0)\n"
                                "signal.signal(signal.SIGUSR1,promote)\n"
                                "(p/'armed').touch()\n"
                                "while True: time.sleep(1)\n"
                            )
                        cmd = control.agent_command(node, folder,
                                                    [sys.executable, "-u", "-c", code])
                        processes.append(subprocess.Popen(cmd, cwd=ROOT,
                                                          stdout=subprocess.DEVNULL,
                                                          stderr=subprocess.PIPE))
                    control.arm()
                    result = control.crash_and_promote()
                    self.assertEqual(result["mode"], "preconnected_tcp")
                    self.assertEqual(result["failed"], 1)
                    self.assertEqual(result["replacement"], 2)
                    self.assertGreaterEqual(result["leader_timer_actual_ns"], 250_000_000)
                    self.assertGreaterEqual(result["leader_exit_wait_ns"], 0)
                    self.assertGreaterEqual(result["controller_notification_ack_ns"],
                                            result["controller_dispatch_ns"])
                    self.assertEqual(set(result["promotion_signal_syscall_ns"]), {"2", "3"})
                    for p in processes:
                        _, err = p.communicate(timeout=10)
                        self.assertEqual(p.returncode, 0, err.decode(errors="replace"))
                    self.assertTrue((root / "2" / "promoted").exists())
                    self.assertTrue((root / "3" / "promoted").exists())
                    self.assertFalse((root / "1" / "pid").exists())
                finally:
                    for p in processes:
                        if p.poll() is None:
                            p.terminate()
                            try:
                                p.communicate(timeout=5)
                            except subprocess.TimeoutExpired:
                                p.kill()
                                p.communicate()
                        if p.stderr:
                            p.stderr.close()

    def test_client_crash_after_service_start(self):
        with tempfile.TemporaryDirectory() as directory:
            folder = pathlib.Path(directory)
            with ClientCrashControl("127.0.0.1", 5, 100, 10) as control:
                code = (
                    "import time\n"
                    "print('READY node=5',flush=True)\n"
                    "time.sleep(.1)\n"
                    "print('HANDOFF_CLIENT_STARTED',flush=True)\n"
                    "while True: time.sleep(1)\n"
                )
                with self.assertRaises(ValueError):
                    control.agent_command(6, folder, [sys.executable])
                cmd = control.agent_command(5, folder, [sys.executable, "-u", "-c", code])
                p = subprocess.Popen(cmd, cwd=ROOT, stdout=subprocess.DEVNULL,
                                     stderr=subprocess.PIPE)
                try:
                    control.arm()
                    result = control.crash()
                    self.assertEqual(result["failed"], 5)
                    self.assertEqual(result["returncode"], -signal.SIGKILL)
                    self.assertGreaterEqual(result["client_timer_actual_ns"], 100_000_000)
                    self.assertGreaterEqual(result["client_exit_wait_ns"], 0)
                    self.assertGreaterEqual(result["exit_unix_ns"], result["kill_unix_ns"])
                    self.assertNotIn("replacement", result)
                    _, err = p.communicate(timeout=10)
                    self.assertEqual(p.returncode, 0, err.decode(errors="replace"))
                    self.assertFalse((folder / "pid").exists())
                    self.assertIn("HANDOFF_CLIENT_STARTED", (folder / "node.log").read_text())
                finally:
                    if p.poll() is None:
                        p.terminate()
                        try:
                            p.communicate(timeout=5)
                        except subprocess.TimeoutExpired:
                            p.kill()
                            p.communicate()
                    if p.stderr:
                        p.stderr.close()

    def test_follower_crash_without_promotion(self):
        with tempfile.TemporaryDirectory() as directory:
            with FollowerCrashControl("127.0.0.1", 2, 50, 10) as control:
                code = "import time; print('READY node=2', flush=True); time.sleep(30)"
                argv = control.agent_command(2, directory, [sys.executable, "-u", "-c", code])
                with subprocess.Popen(argv, cwd=ROOT, stderr=subprocess.PIPE) as process:
                    try:
                        control.arm()
                        result = control.crash()
                        self.assertEqual(result["mode"], "follower_preconnected_tcp")
                        self.assertEqual(result["failed"], 2)
                        self.assertEqual(result["returncode"], -signal.SIGKILL)
                        self.assertNotIn("replacement", result)
                        _, error = process.communicate(timeout=5)
                        self.assertEqual(process.returncode, 0, error.decode())
                    finally:
                        if process.poll() is None:
                            process.terminate()
                            process.wait(timeout=5)

    def test_client_self_crash_preserves_write_receipt(self):
        code = (
            "import os, signal, struct, sys, time\n"
            "fd=int(sys.argv[1].split('=')[1])\n"
            "now=time.time_ns()\n"
            "os.write(fd, struct.pack('=QQQQ', (5<<48)|7, 12, now, now+1))\n"
            "os.kill(os.getpid(), signal.SIGKILL)\n"
        )
        with tempfile.TemporaryDirectory() as directory:
            with ClientCrashControl("127.0.0.1", 5, 100, 5, on_write=True) as control:
                argv = control.agent_command(5, directory, [sys.executable, "-u", "-c", code])
                with subprocess.Popen(argv, cwd=ROOT, stderr=subprocess.PIPE) as process:
                    try:
                        control.arm()
                        result = control.crash()
                        self.assertEqual(result["mode"], "client_after_protected_write_post")
                        self.assertEqual(result["request"], (5 << 48) | 7)
                        self.assertEqual(result["position"], 12)
                        self.assertEqual(result["kill_unix_ns"] - result["before_post_ns"], 1)
                        _, error = process.communicate(timeout=5)
                        self.assertEqual(process.returncode, 0, error.decode())
                    finally:
                        if process.poll() is None:
                            process.terminate()
                            process.wait(timeout=5)

    def test_reject_invalid_membership(self):
        with self.assertRaises(ValueError):
            RecoveryControl("127.0.0.1", (1, 2, 2), 100, 1)
        with self.assertRaises(ValueError):
            RecoveryControl("127.0.0.1", (1, 2, 3), 0, 1)


if __name__ == "__main__":
    unittest.main()
