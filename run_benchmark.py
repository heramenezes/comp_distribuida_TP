import argparse
import csv
import json
import os
import platform
import statistics
import subprocess
import sys
import time

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "src")))

from coordinator import Coordinator
from tsp import generate_tsp_instance, compute_distance_matrix, solve_tsp_sequential
from utils import http_get_json

ROOT = os.path.abspath(os.path.dirname(__file__))
WORKER_SCRIPT = os.path.join(ROOT, "src", "worker.py")
OUT_DIR = os.path.join(ROOT, "resultados")
PORT_BASE = 19221


def start_worker(node_id, port):
    env = os.environ.copy()
    env.pop("ALLOW_CRASH", None)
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


def sequential_once(num_cities, seed, depth):
    cities = generate_tsp_instance(num_cities=num_cities, seed=seed)
    matrix = compute_distance_matrix(cities)
    result = solve_tsp_sequential(matrix, prefix_depth=depth)
    return result["execution_time_sec"], result["best_cost"], result["evaluated_paths"], result["pruned_branches"]


def distributed_once(num_cities, seed, depth, worker_count, task_timeout, repeat_index):
    # Porta nova a cada repeticao para nao esbarrar em TIME_WAIT.
    port0 = PORT_BASE + repeat_index * 10
    procs = []
    urls = []
    for i in range(worker_count):
        port = port0 + i
        procs.append(start_worker(f"worker-{i + 1}", port))
        urls.append(f"http://127.0.0.1:{port}")
    try:
        for url in urls:
            if not wait_health(url):
                raise RuntimeError(f"Worker nao respondeu: {url}")
        coord = Coordinator(node_id="coordinator", worker_urls=urls)
        summary = coord.solve_distributed(
            num_cities=num_cities,
            seed=seed,
            prefix_depth=depth,
            benchmark_sequential=False,
            task_timeout=task_timeout,
        )
        return summary
    finally:
        stop_workers(procs)


def write_csv(path, fieldnames, rows):
    with open(path, "w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow(row)


def save_speedup_plot(summary_rows, path):
    os.environ["MPLCONFIGDIR"] = os.path.join(OUT_DIR, ".mplconfig")
    os.makedirs(os.environ["MPLCONFIGDIR"], exist_ok=True)
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    by_workers = {}
    for row in summary_rows:
        if row["mode"] != "distributed":
            continue
        by_workers.setdefault(row["workers"], []).append(row)

    plt.figure(figsize=(7, 4.5))
    for workers in sorted(by_workers):
        points = sorted(by_workers[workers], key=lambda item: item["n"])
        xs = [item["n"] for item in points]
        ys = [item["speedup_mean"] for item in points]
        plt.plot(xs, ys, marker="o", linewidth=1.6, label=f"{workers} workers")

    plt.axhline(1.0, color="#888888", linestyle=":", linewidth=1)
    plt.xlabel("Cidades (N)")
    plt.ylabel("Speedup medio")
    plt.title("TSP distribuido contra a execucao sequencial")
    plt.grid(True, linestyle=":", alpha=0.6)
    plt.legend()
    plt.tight_layout()
    plt.savefig(path, dpi=160)
    plt.close()


def aggregate(raw_rows):
    groups = {}
    for row in raw_rows:
        key = (row["n"], row["mode"], row["workers"])
        groups.setdefault(key, []).append(row)

    seq_mean = {}
    for (n, mode, _workers), rows in groups.items():
        if mode == "sequential":
            seq_mean[n] = statistics.mean(row["time_sec"] for row in rows)

    summary = []
    for (n, mode, workers) in sorted(groups):
        rows = groups[(n, mode, workers)]
        times = [row["time_sec"] for row in rows]
        mean = statistics.mean(times)
        stdev = statistics.stdev(times) if len(times) > 1 else 0.0
        if mode == "sequential" or mean == 0 or n not in seq_mean:
            speedup = 1.0 if mode == "sequential" else None
            efficiency = 1.0 if mode == "sequential" else None
        else:
            speedup = seq_mean[n] / mean
            efficiency = speedup / workers
        evaluated = [row["evaluated_paths"] for row in rows]
        pruned = [row["pruned_branches"] for row in rows]
        summary.append({
            "n": n,
            "mode": mode,
            "workers": workers,
            "time_mean": round(mean, 4),
            "time_stdev": round(stdev, 4),
            "speedup_mean": None if speedup is None else round(speedup, 4),
            "efficiency_mean": None if efficiency is None else round(efficiency, 4),
            "evaluated_paths_mean": round(statistics.mean(evaluated), 1),
            "pruned_branches_mean": round(statistics.mean(pruned), 1),
            "cost_ok": all(row["cost_ok"] for row in rows),
        })
    return summary


def main():
    parser = argparse.ArgumentParser(description="Bateria de desempenho do TSP distribuido.")
    parser.add_argument("--cities", type=int, nargs="+", default=[11, 12, 13, 14])
    parser.add_argument("--workers", type=int, nargs="+", default=[1, 2, 4])
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--depth", type=int, default=2)
    parser.add_argument("--task-timeout", type=float, default=180.0)
    args = parser.parse_args()

    os.makedirs(OUT_DIR, exist_ok=True)
    raw_rows = []
    any_bad = False

    reference_cost = {}
    for n in args.cities:
        _time_sec, best_cost, _evaluated, _pruned = sequential_once(n, args.seed, args.depth)
        reference_cost[n] = best_cost

    for n in args.cities:
        for repeat in range(1, args.repeats + 1):
            time_sec, best_cost, evaluated, pruned = sequential_once(n, args.seed, args.depth)
            cost_ok = round(abs(best_cost - reference_cost[n]), 4) == 0
            any_bad = any_bad or not cost_ok
            raw_rows.append({
                "n": n,
                "mode": "sequential",
                "workers": 1,
                "repeat": repeat,
                "seed": args.seed,
                "depth": args.depth,
                "time_sec": time_sec,
                "best_cost": best_cost,
                "cost_ok": cost_ok,
                "evaluated_paths": evaluated,
                "pruned_branches": pruned,
                "failure_detected": 0,
                "reassignments": 0,
            })
            print(f"[seq] N={n} rep={repeat} t={time_sec}s custo={best_cost} ok={cost_ok}")

        for workers in args.workers:
            for repeat in range(1, args.repeats + 1):
                print(f"[dist] N={n} workers={workers} rep={repeat} ...")
                try:
                    summary = distributed_once(
                        num_cities=n,
                        seed=args.seed,
                        depth=args.depth,
                        worker_count=workers,
                        task_timeout=args.task_timeout,
                        repeat_index=(n * 100) + (workers * 10) + repeat,
                    )
                    best_cost = summary["global_best_cost"]
                    cost_ok = round(abs(best_cost - reference_cost[n]), 4) == 0
                    raw_rows.append({
                        "n": n,
                        "mode": "distributed",
                        "workers": workers,
                        "repeat": repeat,
                        "seed": args.seed,
                        "depth": args.depth,
                        "time_sec": summary["distributed_time_sec"],
                        "best_cost": best_cost,
                        "cost_ok": cost_ok,
                        "evaluated_paths": summary["total_evaluated_paths"],
                        "pruned_branches": summary["total_pruned_branches"],
                        "failure_detected": summary["failure_detected"],
                        "reassignments": summary["reassignments"],
                    })
                    print(f"       t={summary['distributed_time_sec']}s custo={best_cost} ok={cost_ok}")
                except Exception as exc:
                    cost_ok = False
                    raw_rows.append({
                        "n": n,
                        "mode": "distributed",
                        "workers": workers,
                        "repeat": repeat,
                        "seed": args.seed,
                        "depth": args.depth,
                        "time_sec": 0.0,
                        "best_cost": "",
                        "cost_ok": False,
                        "evaluated_paths": 0,
                        "pruned_branches": 0,
                        "failure_detected": "",
                        "reassignments": "",
                    })
                    print(f"       ERRO: {exc}")
                any_bad = any_bad or not cost_ok

    # Linhas com best_cost vazio nao entram na media.
    measurable = [row for row in raw_rows if row["best_cost"] != ""]
    summary_rows = aggregate(measurable)
    speedup_rows = [
        {
            "n": row["n"],
            "workers": row["workers"],
            "speedup_mean": row["speedup_mean"],
            "efficiency_mean": row["efficiency_mean"],
        }
        for row in summary_rows
        if row["mode"] == "distributed"
    ]

    raw_fields = [
        "n", "mode", "workers", "repeat", "seed", "depth",
        "time_sec", "best_cost", "cost_ok",
        "evaluated_paths", "pruned_branches",
        "failure_detected", "reassignments",
    ]
    summary_fields = [
        "n", "mode", "workers", "time_mean", "time_stdev",
        "speedup_mean", "efficiency_mean",
        "evaluated_paths_mean", "pruned_branches_mean", "cost_ok",
    ]
    speedup_fields = ["n", "workers", "speedup_mean", "efficiency_mean"]

    write_csv(os.path.join(OUT_DIR, "benchmark_raw.csv"), raw_fields, raw_rows)
    write_csv(os.path.join(OUT_DIR, "benchmark_summary.csv"), summary_fields, summary_rows)
    write_csv(os.path.join(OUT_DIR, "speedup.csv"), speedup_fields, speedup_rows)

    document = {
        "seed": args.seed,
        "depth": args.depth,
        "repeats": args.repeats,
        "cities": args.cities,
        "workers": args.workers,
        "platform_system": platform.system(),
        "platform_processor": platform.processor(),
        "rows": summary_rows,
    }
    with open(os.path.join(OUT_DIR, "benchmark_summary.json"), "w", encoding="utf-8") as fh:
        json.dump(document, fh, indent=2)
        fh.write("\n")

    plot_path = os.path.join(OUT_DIR, "speedup.png")
    try:
        save_speedup_plot(summary_rows, plot_path)
        print(f"[*] Grafico em {plot_path}")
    except Exception as exc:
        print(f"[!] Nao foi possivel gravar speedup.png: {exc}")
        any_bad = True

    print(f"[*] CSVs e JSON em {OUT_DIR}")
    return 1 if any_bad else 0


if __name__ == "__main__":
    sys.exit(main())
