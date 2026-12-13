import os
import sys
import subprocess
import time
import unittest
from unittest.mock import patch

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "src")))

from coordinator import Coordinator, reassign_or_local, classify_dispatch_failure, recovery_mode_of
from tsp import generate_tsp_instance, compute_distance_matrix, solve_tsp_sequential
from utils import http_get_json, http_post_json

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
WORKER_SCRIPT = os.path.join(ROOT, "src", "worker.py")
N = 8
SEED = 123


def sequential_cost():
    cities = generate_tsp_instance(num_cities=N, seed=SEED)
    matrix = compute_distance_matrix(cities)
    return solve_tsp_sequential(matrix)["best_cost"]


def start_worker(node_id, port, allow_crash=False):
    env = os.environ.copy()
    env.pop("ALLOW_CRASH", None)
    if allow_crash:
        env["ALLOW_CRASH"] = "1"
    return subprocess.Popen(
        [sys.executable, WORKER_SCRIPT, "--id", node_id, "--host", "127.0.0.1", "--port", str(port)],
        env=env,
        cwd=ROOT,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


def stop_worker(proc):
    if proc is None or proc.poll() is not None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=5)


def wait_health(url, timeout=10.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        status, _data = http_get_json(f"{url}/health", timeout=1.0)
        if status == 200:
            return True
        time.sleep(0.1)
    return False


class TestRecoveryHelpers(unittest.TestCase):

    def test_reassign_picks_the_other_live_url(self):
        urls = ["http://127.0.0.1:9001", "http://127.0.0.1:9002"]
        self.assertEqual(reassign_or_local(urls, urls[0]), urls[1])
        self.assertEqual(reassign_or_local(urls, urls[1]), urls[0])

    def test_reassign_returns_none_when_only_the_failed_url_remains(self):
        url = "http://127.0.0.1:9001"
        self.assertIsNone(reassign_or_local([url], url))
        self.assertIsNone(reassign_or_local([], url))

    def test_classify_dispatch_failure(self):
        self.assertFalse(classify_dispatch_failure(200, {"best_cost": 10.5}))
        self.assertFalse(classify_dispatch_failure(200, {"best_cost": None}))
        self.assertTrue(classify_dispatch_failure(503, {"error": "down"}))
        self.assertTrue(classify_dispatch_failure(500, {"error": "boom"}))
        self.assertTrue(classify_dispatch_failure(200, {}))
        self.assertTrue(classify_dispatch_failure(200, None))

    def test_failed_retry_is_mixed_and_direct_local_is_not(self):
        self.assertEqual(recovery_mode_of(0, 1, 1), "mixed")
        self.assertEqual(recovery_mode_of(0, 1, 0), "local")
        self.assertEqual(recovery_mode_of(1, 0, 1), "reassign")
        self.assertEqual(recovery_mode_of(1, 1, 1), "mixed")


class TestFaultIntegration(unittest.TestCase):

    def setUp(self):
        self.procs = []

    def tearDown(self):
        for proc in self.procs:
            stop_worker(proc)

    def _expect_same_cost(self, summary):
        self.assertAlmostEqual(summary["global_best_cost"], sequential_cost(), places=4)
        self.assertEqual(summary["partitions_completed"], summary["partitions_expected"])

    def test_t1_closed_port_is_excluded_before_dispatch(self):
        port = 18721
        alive = f"http://127.0.0.1:{port}"
        closed = "http://127.0.0.1:18722"
        self.procs.append(start_worker("worker-1", port))
        self.assertTrue(wait_health(alive))

        coord = Coordinator(worker_urls=[alive, closed])
        summary = coord.solve_distributed(
            num_cities=N,
            seed=SEED,
            prefix_depth=2,
            benchmark_sequential=True,
            task_timeout=30.0,
        )

        self._expect_same_cost(summary)
        self.assertEqual(summary["failure_detected"], 0)
        self.assertEqual(summary["recovery_mode"], "none")
        self.assertTrue(summary["cost_matches_sequential"])

    def test_t2_crash_during_task_still_matches_sequential(self):
        port_a = 18731
        port_b = 18732
        url_a = f"http://127.0.0.1:{port_a}"
        url_b = f"http://127.0.0.1:{port_b}"
        self.procs.append(start_worker("worker-1", port_a, allow_crash=True))
        self.procs.append(start_worker("worker-2", port_b, allow_crash=True))
        self.assertTrue(wait_health(url_a))
        self.assertTrue(wait_health(url_b))

        coord = Coordinator(worker_urls=[url_a, url_b])
        summary = coord.solve_distributed(
            num_cities=N,
            seed=SEED,
            prefix_depth=2,
            benchmark_sequential=True,
            task_timeout=30.0,
            crash_urls=[url_b],
        )

        self._expect_same_cost(summary)
        self.assertTrue(summary["cost_matches_sequential"])
        self.assertGreaterEqual(summary["failure_detected"], 1)
        self.assertTrue(
            summary["reassignments"] >= 1 or summary["local_fallback_partitions"] >= 1
        )

        history = coord.clock.get_history()
        failed_sends = [
            ev for ev in history
            if ev["type"] == "SEND" and ev["description"].startswith("DISPATCH_batch_2 ")
        ]
        dead_receives = [
            ev for ev in history
            if ev["type"] == "RECEIVE" and ev["description"].startswith("RESULT_batch_2 ")
        ]
        retry_sends = [
            ev for ev in history
            if ev["type"] == "SEND" and ev["description"].startswith("DISPATCH_batch_2_retry")
        ]
        local_ticks = [
            ev for ev in history
            if ev["type"] == "INTERNAL" and ev["description"].startswith("PARTICAO_LOCAL_batch_2")
        ]
        self.assertTrue(failed_sends)
        self.assertEqual(dead_receives, [])
        self.assertTrue(retry_sends or local_ticks)

    def test_t3_no_workers_falls_back_locally(self):
        coord = Coordinator(worker_urls=[
            "http://127.0.0.1:18741",
            "http://127.0.0.1:18742",
        ])
        summary = coord.solve_distributed(
            num_cities=N,
            seed=SEED,
            prefix_depth=2,
            benchmark_sequential=True,
            task_timeout=5.0,
        )

        self._expect_same_cost(summary)
        self.assertEqual(summary["recovery_mode"], "local")
        self.assertGreaterEqual(summary["local_fallback_partitions"], 1)
        self.assertTrue(summary["cost_matches_sequential"])

    def test_crash_endpoint_is_refused_without_the_env_flag(self):
        port = 18751
        url = f"http://127.0.0.1:{port}"
        proc = start_worker("worker-1", port, allow_crash=False)
        self.procs.append(proc)
        self.assertTrue(wait_health(url))

        status, _body = http_post_json(f"{url}/crash", {}, timeout=3.0)
        self.assertEqual(status, 403)
        self.assertTrue(wait_health(url))
        self.assertIsNone(proc.poll())

    def test_crash_endpoint_kills_the_process_when_enabled(self):
        port = 18761
        url = f"http://127.0.0.1:{port}"
        proc = start_worker("worker-1", port, allow_crash=True)
        self.procs.append(proc)
        self.assertTrue(wait_health(url))

        status, _body = http_post_json(f"{url}/crash", {}, timeout=3.0)
        self.assertEqual(status, 200)
        deadline = time.time() + 5
        while time.time() < deadline and proc.poll() is None:
            time.sleep(0.1)
        self.assertIsNotNone(proc.poll())

    def test_health_does_not_tick_lamport(self):
        port = 18941
        url = f"http://127.0.0.1:{port}"
        self.procs.append(start_worker("worker-1", port))
        self.assertTrue(wait_health(url))

        _status, first = http_get_json(f"{url}/health", timeout=3.0)
        _status, second = http_get_json(f"{url}/health", timeout=3.0)
        self.assertEqual(first["lamport_clock"], 0)
        self.assertEqual(second["lamport_clock"], 0)

    def test_empty_partitions_are_not_dispatch_failures(self):
        ports = list(range(18951, 18959))
        urls = []
        for index, port in enumerate(ports):
            self.procs.append(start_worker(f"worker-{index + 1}", port))
            urls.append(f"http://127.0.0.1:{port}")
        for url in urls:
            self.assertTrue(wait_health(url))

        coord = Coordinator(worker_urls=urls)
        summary = coord.solve_distributed(
            num_cities=4,
            seed=1,
            prefix_depth=2,
            benchmark_sequential=False,
            task_timeout=20.0,
        )
        matrix = compute_distance_matrix(generate_tsp_instance(num_cities=4, seed=1))
        expected = solve_tsp_sequential(matrix, prefix_depth=2)["best_cost"]
        self.assertAlmostEqual(summary["global_best_cost"], expected, places=4)
        self.assertEqual(summary["failure_detected"], 0)
        self.assertEqual(summary["reassignments"], 0)
        self.assertEqual(summary["recovery_mode"], "none")

    def test_failed_reassignment_marks_mixed_and_keeps_cost(self):
        port_a = 18971
        port_b = 18972
        url_a = f"http://127.0.0.1:{port_a}"
        url_b = f"http://127.0.0.1:{port_b}"
        self.procs.append(start_worker("worker-1", port_a, allow_crash=True))
        self.procs.append(start_worker("worker-2", port_b, allow_crash=True))
        self.assertTrue(wait_health(url_a))
        self.assertTrue(wait_health(url_b))

        coord = Coordinator(worker_urls=[url_a, url_b])
        closed = "http://127.0.0.1:1"
        with patch("coordinator.reassign_or_local", return_value=closed):
            summary = coord.solve_distributed(
                num_cities=N,
                seed=SEED,
                prefix_depth=2,
                benchmark_sequential=False,
                task_timeout=30.0,
                crash_urls=[url_b],
            )

        self._expect_same_cost(summary)
        self.assertEqual(summary["recovery_mode"], "mixed")
        self.assertEqual(summary["reassignments"], 0)
        self.assertGreaterEqual(summary["local_fallback_partitions"], 1)
        self.assertGreaterEqual(summary["failure_detected"], 2)


if __name__ == "__main__":
    unittest.main()
