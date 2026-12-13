import json
import os
import subprocess
import sys
import time

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "src")))

from coordinator import Coordinator
from tsp import generate_tsp_instance, compute_distance_matrix, solve_tsp_sequential
from utils import http_get_json

ROOT = os.path.abspath(os.path.dirname(__file__))
WORKER_SCRIPT = os.path.join(ROOT, "src", "worker.py")
OUT_PATH = os.path.join(ROOT, "resultados", "falhas.json")
N = 12
SEED = 42
DEPTH = 2
PORT_A = 19111
PORT_B = 19112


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


def stop_workers(procs):
    for proc in procs:
        if proc.poll() is None:
            proc.terminate()
    for proc in procs:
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


def scenario_record(name, summary, sequential_cost):
    distributed = summary["global_best_cost"]
    cost_ok = round(abs(distributed - sequential_cost), 4) == 0
    return {
        "scenario": name,
        "distributed_cost": distributed,
        "sequential_cost": sequential_cost,
        "cost_ok": cost_ok,
        "failure_detected": summary["failure_detected"],
        "reassignments": summary["reassignments"],
        "local_fallback_partitions": summary["local_fallback_partitions"],
        "recovery_mode": summary["recovery_mode"],
        "time_sec": summary["distributed_time_sec"],
        "lamport_history": summary["lamport_history"],
    }


def solve(worker_urls, crash_urls=None, task_timeout=60.0):
    coord = Coordinator(node_id="coordinator", worker_urls=worker_urls)
    return coord.solve_distributed(
        num_cities=N,
        seed=SEED,
        prefix_depth=DEPTH,
        benchmark_sequential=False,
        task_timeout=task_timeout,
        crash_urls=crash_urls or [],
    )


def main():
    cities = generate_tsp_instance(num_cities=N, seed=SEED)
    matrix = compute_distance_matrix(cities)
    sequential_cost = solve_tsp_sequential(matrix, prefix_depth=DEPTH)["best_cost"]

    url_a = f"http://127.0.0.1:{PORT_A}"
    url_b = f"http://127.0.0.1:{PORT_B}"
    scenarios = []

    procs = [start_worker("worker-1", PORT_A, allow_crash=False)]
    try:
        if not wait_health(url_a):
            raise RuntimeError(f"Worker nao subiu: {url_a}")
        # Porta B fica fechada: o health check tira esse no antes do despacho.
        summary = solve([url_a, url_b])
        scenarios.append(scenario_record("ausente_no_inicio", summary, sequential_cost))
    finally:
        stop_workers(procs)

    procs = [
        start_worker("worker-1", PORT_A, allow_crash=True),
        start_worker("worker-2", PORT_B, allow_crash=True),
    ]
    try:
        if not wait_health(url_a) or not wait_health(url_b):
            raise RuntimeError("Workers do cenario de queda nao subiram.")
        summary = solve([url_a, url_b], crash_urls=[url_b])
        scenarios.append(scenario_record("queda_durante_tarefa", summary, sequential_cost))
    finally:
        stop_workers(procs)

    summary = solve([url_a, url_b], task_timeout=10.0)
    scenarios.append(scenario_record("todos_indisponiveis", summary, sequential_cost))

    os.makedirs(os.path.dirname(OUT_PATH), exist_ok=True)
    payload = {
        "num_cities": N,
        "seed": SEED,
        "prefix_depth": DEPTH,
        "scenarios": scenarios,
    }
    with open(OUT_PATH, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, indent=2)
        fh.write("\n")

    print(f"[*] Gravado {OUT_PATH}")
    failed = [item["scenario"] for item in scenarios if not item["cost_ok"]]
    for item in scenarios:
        print(
            f"    {item['scenario']}: cost_ok={item['cost_ok']} "
            f"mode={item['recovery_mode']} falhas={item['failure_detected']} "
            f"reatribuicoes={item['reassignments']} local={item['local_fallback_partitions']}"
        )
    if failed:
        print(f"[!] Custo divergente em: {', '.join(failed)}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
