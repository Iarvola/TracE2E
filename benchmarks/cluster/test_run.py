import copy
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time
import unittest

import run


class BenchmarkConfigurationTests(unittest.TestCase):
    def setUp(self):
        self.config = {
            "binary": "/opt/cluster_bench",
            "workdir": "/tmp",
            "worker_revision": "test",
            "middleware_revision": "test",
            "receiver": {"host": "receiver", "address": "192.0.2.1", "interface": "eth0"},
            "sources": [
                {"host": "source", "address": "192.0.2.2", "interface": "ib0"}
            ],
            "cases": [
                {"sources": 0, "files": 0, "clients": 1},
                {"sources": 1, "files": 5, "clients": 2},
            ],
        }

    def test_valid_config_sets_defaults(self):
        run.validate(self.config)
        self.assertEqual(self.config["repetitions"], 3)

    def test_rejects_missing_sources_and_invalid_cases(self):
        for case in (
            {"sources": 0, "files": 1, "clients": 1},
            {"sources": 1, "files": 0, "clients": 1},
            {"sources": 2, "files": 2, "clients": 1},
            {"sources": 1, "files": 1, "clients": 0},
        ):
            config = copy.deepcopy(self.config)
            config["cases"] = [case]
            with self.subTest(case=case), self.assertRaises(ValueError):
                run.validate(config)

    def test_rejects_unsafe_interface(self):
        self.config["receiver"]["interface"] = "../eth0"
        with self.assertRaises(ValueError):
            run.validate(self.config)

    def test_verify_requires_expected_files_and_nodes(self):
        receiver = self.config["receiver"]
        sources = self.config["sources"]
        refs = run.parse_references(
            "REF\t192.0.2.1\tother\t\n"
            "REF\t192.0.2.2\tfile\t/tmp/source-0\n"
            "REF\t192.0.2.2\tother\t\n"
        )
        run.verify_references(refs, sources, ["/tmp/source"], [1], receiver)
        with self.assertRaisesRegex(RuntimeError, "missing 1"):
            run.verify_references(refs, sources, ["/tmp/source"], [2], receiver)
        with self.assertRaisesRegex(RuntimeError, "remote provenance nodes"):
            run.verify_references(refs, [], [], [], receiver)

    def test_percentiles_use_nearest_rank(self):
        values = list(range(1, 101))
        self.assertEqual(run.percentile(values, 95), 95)
        self.assertEqual(run.percentile(values, 99), 99)


class LocalIntegrationTests(unittest.TestCase):
    def test_local_only_case_against_middleware(self):
        root = Path(__file__).resolve().parents[2]
        middleware_binary = root / "target/debug/trace2e_middleware"
        worker_binary = root / "target/debug/examples/cluster_bench"
        if not middleware_binary.is_file() or not worker_binary.is_file():
            self.skipTest("build the debug middleware and cluster_bench example first")

        def free_port():
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
                return sock.getsockname()[1]

        with tempfile.TemporaryDirectory(prefix="trace2e-cluster-test-") as directory:
            tmp = Path(directory).resolve()
            middleware_port, receiver_port = free_port(), free_port()
            ssh = tmp / "ssh"
            ssh.write_text(
                "#!/usr/bin/env python3\n"
                "import os, shlex, sys\n"
                "args = shlex.split(sys.argv[-1])\n"
                "os.execvp(args[0], args)\n"
            )
            ssh.chmod(0o755)
            node = {
                "host": "local",
                "address": "127.0.0.1",
                "interface": "lo",
                "middleware_url": f"http://127.0.0.1:{middleware_port}",
            }
            config = {
                "binary": str(worker_binary),
                "workdir": str(tmp),
                "worker_revision": "test",
                "middleware_revision": "test",
                "receiver": node,
                "sources": [],
                "port": receiver_port,
                "timeout": 30,
                "warmup": 1,
                "samples": 3,
                "repetitions": 1,
                "cases": [{"sources": 0, "files": 0, "clients": 2}],
            }
            config_path = tmp / "config.json"
            config_path.write_text(json.dumps(config))
            env = os.environ.copy()
            env["PATH"] = str(tmp) + os.pathsep + env["PATH"]
            middleware = subprocess.Popen(
                [str(middleware_binary), "--address", "127.0.0.1", "--port", str(middleware_port)],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
            )
            try:
                for _ in range(100):
                    if middleware.poll() is not None:
                        self.fail(middleware.stderr.read().decode())
                    try:
                        with socket.create_connection(("127.0.0.1", middleware_port), timeout=0.1):
                            break
                    except OSError:
                        time.sleep(0.05)
                else:
                    self.fail("middleware did not start")
                subprocess.run(
                    ["python3", str(Path(run.__file__)), str(config_path), "--output", str(tmp / "results")],
                    env=env,
                    check=True,
                    timeout=90,
                )
                summary = json.loads((tmp / "results/case-0-rep-0.json").read_text())
                self.assertEqual(summary["operations"], 6)
                manifest = json.loads((tmp / "results/manifest.json").read_text())
                self.assertEqual(manifest["status"], "completed")
                self.assertEqual(list(tmp.glob("trace2e-bench-*-result")), [])
            finally:
                middleware.terminate()
                middleware.wait(timeout=10)
                middleware.stderr.close()


if __name__ == "__main__":
    unittest.main()
