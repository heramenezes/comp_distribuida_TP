import sys
import os
import subprocess
import time

# Adiciona o diretorio src pro python achar nossos arquivos
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "src")))

from coordinator import Coordinator
from utils import http_get_json

ROOT = os.path.abspath(os.path.dirname(__file__))
WORKER_SCRIPT = os.path.join(ROOT, "src", "worker.py")


def start_worker(node_id: str, port: int) -> subprocess.Popen:
    env = os.environ.copy()
    env.pop("ALLOW_CRASH", None)
    return subprocess.Popen(
        [sys.executable, WORKER_SCRIPT, "--id", node_id, "--host", "127.0.0.1", "--port", str(port)],
        env=env,
        cwd=ROOT,
    )


def stop_workers(procs) -> None:
    for proc in procs:
        if proc.poll() is None:
            proc.terminate()
    for proc in procs:
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)


def wait_health(url: str, timeout: float = 10.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        status, _data = http_get_json(f"{url}/health", timeout=1.0)
        if status == 200:
            return True
        time.sleep(0.1)
    return False


def fetch_history(url: str):
    status, data = http_get_json(f"{url}/history", timeout=3.0)
    if status != 200 or not isinstance(data, dict):
        return []
    return data.get("history", [])


def main():
    import argparse
    parser = argparse.ArgumentParser(description="Executa demonstracao local do sistema distribuido.")
    parser.add_argument("--cities", type=int, default=12, help="Quantidade de cidades do TSP (sugestao: 11 a 14)")
    parser.add_argument("--seed", type=int, default=42, help="Seed deterministica")
    args = parser.parse_args()

    num_cities = args.cities
    seed = args.seed
    urls = ["http://127.0.0.1:8001", "http://127.0.0.1:8002"]

    print("=" * 75)
    print("      DEMONSTRACAO DO SISTEMA DISTRIBUIDO DE OTIMIZACAO (TSP)")
    print("  Requisitos: Web Services (HTTP/REST) & Relogios Logicos de Lamport")
    print("=" * 75)

    print("\n[Passo 1/4] Subindo os workers como processos...")
    procs = [
        start_worker("worker-1", 8001),
        start_worker("worker-2", 8002),
    ]
    try:
        print("\n[Passo 2/4] Coordenador checando se os workers estao online via HTTP GET...")
        coord = Coordinator(node_id="coordinator", worker_urls=urls)
        for url in urls:
            if not wait_health(url):
                print(f"  [FALHA] Nao conseguiu conectar em {url}")
                sys.exit(1)
        worker_status = coord.check_workers()
        for url, ok, data in worker_status:
            if ok:
                print(f"  [OK] Conectou em {url} -> No: {data.get('node_id')} | Relogio: {data.get('lamport_clock')}")
            else:
                print(f"  [FALHA] Nao conseguiu conectar em {url}")
                sys.exit(1)

        print(f"\n[Passo 3/4] Resolvendo TSP para {num_cities} cidades (seed={seed})...")
        coord.solve_distributed(
            num_cities=num_cities,
            seed=seed,
            prefix_depth=2,
            benchmark_sequential=True,
        )

        print("\n[Passo 4/4] Linha do tempo dos Relogios Logicos de Lamport (ordem causal)...")
        print("-" * 75)
        print(f"{'No':<14} | {'Tipo':<8} | {'Descricao':<32} | {'Relogio':<12}")
        print("-" * 75)

        all_events = list(coord.clock.get_history())
        for url in urls:
            all_events.extend(fetch_history(url))

        all_events.sort(key=lambda e: (e["clock_after"], e["node_id"]))

        for ev in all_events:
            node = ev["node_id"]
            etype = ev["type"]
            desc = ev["description"][:30]
            clock_trans = f"{ev['clock_before']} -> {ev['clock_after']}"
            print(f"{node:<14} | {etype:<8} | {desc:<32} | {clock_trans:<12}")

        print("-" * 75)
        print("\n[*] Tudo finalizado com sucesso!\n")
    finally:
        print("\n[*] Fechando os workers...")
        stop_workers(procs)


if __name__ == "__main__":
    main()
