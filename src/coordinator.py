import sys
import os
import argparse
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from http.server import HTTPServer, ThreadingHTTPServer, BaseHTTPRequestHandler
from typing import List, Dict, Any, Optional, Tuple

sys.path.insert(0, os.path.abspath(os.path.dirname(__file__)))
from clock import LamportClock
from tsp import (
    generate_tsp_instance,
    compute_distance_matrix,
    generate_subproblems,
    partition_tasks,
    solve_tsp_sequential,
    solve_tsp_branch_and_bound,
    save_tsp_plot,
)
from utils import http_post_json, http_get_json, send_json_response, parse_json_request


# Proxima URL viva, ou None quando so resta executar a particao no coordenador.
def reassign_or_local(live_urls: List[str], failed_url: str) -> Optional[str]:
    for url in live_urls:
        if url != failed_url:
            return url
    return None


# True quando o POST /task nao trouxe uma resposta concluida.
# HTTP 200 com best_cost null e particao terminada sem candidato, nao falha.
def classify_dispatch_failure(status_code: int, body: Optional[Dict[str, Any]]) -> bool:
    if status_code != 200:
        return True
    if not isinstance(body, dict) or "best_cost" not in body:
        return True
    return False


def recovery_mode_of(
    reassignments: int,
    local_fallback_partitions: int,
    reassignment_attempts: int = 0,
) -> str:
    attempted = reassignment_attempts > 0 or reassignments > 0
    if attempted and local_fallback_partitions:
        return "mixed"
    if reassignments:
        return "reassign"
    if local_fallback_partitions:
        return "local"
    return "none"

# Classe principal do Coordenador (no mestre)
# Ele cria o problema, quebra em tarefas, manda pros workers em paralelo
# e controla o relogio de lamport a cada envio/recepcao
class Coordinator:
    def __init__(self, node_id: str = "coordinator", worker_urls: Optional[List[str]] = None):
        self.node_id = node_id
        self.worker_urls = worker_urls or ["http://127.0.0.1:8001", "http://127.0.0.1:8002"]
        self.clock = LamportClock(node_id=node_id)
        self.last_solution: Optional[Dict[str, Any]] = None

    # Manda um ping /health em cada worker pra ver se tao vivos antes de mandar trabalho
    def check_workers(self) -> List[Tuple[str, bool, Optional[Dict[str, Any]]]]:
        results = []
        for url in self.worker_urls:
            status_code, data = http_get_json(f"{url}/health", timeout=3.0)
            if status_code == 200:
                results.append((url, True, data))
            else:
                results.append((url, False, data))
        return results

    # Despacha uma tarefa individual pra um worker via POST /task
    def _dispatch_task_to_worker(
        self,
        worker_url: str,
        task_id: str,
        dist_matrix: List[List[float]],
        prefixes: List[List[int]],
        best_known_cost: float,
        task_timeout: float = 120.0,
        crash_before_compute: bool = False,
    ) -> Dict[str, Any]:
        # Regra 2 de Lamport: incrementa antes de mandar a requisicao HTTP.
        # Se o POST falhar, o incremento fica: o envio aconteceu e nao ha receive.
        send_clock = self.clock.send_event(
            target_node=worker_url,
            description=f"DISPATCH_{task_id} ({len(prefixes)} prefixos)",
        )

        payload = {
            "sender_id": self.node_id,
            "sender_clock": send_clock,
            "task_id": task_id,
            "distance_matrix": dist_matrix,
            "prefixes": prefixes,
            "best_known_cost": best_known_cost,
        }
        if crash_before_compute:
            payload["crash_before_compute"] = True

        start_http = time.perf_counter()
        status_code, response_data = http_post_json(
            f"{worker_url}/task", payload, timeout=task_timeout
        )
        http_latency = time.perf_counter() - start_http

        if classify_dispatch_failure(status_code, response_data):
            raise RuntimeError(f"Erro no worker {worker_url}: HTTP {status_code} - {response_data}")

        worker_id = response_data.get("worker_id", worker_url)
        worker_clock = response_data.get("sender_clock", 0)

        # Regra 3 de Lamport: chegou a resposta do worker com o resultado!
        # Atualiza: max(local, worker_clock) + 1
        new_clock = self.clock.receive_event(
            sender_node=worker_id,
            received_clock=worker_clock,
            description=f"RESULT_{task_id} (Custo: {response_data.get('best_cost')})",
        )

        response_data["http_latency_sec"] = round(http_latency, 4)
        response_data["coordinator_clock_after_recv"] = new_clock
        return response_data

    # Funcao principal que orquestra a solucao do TSP
    def _solve_partition_locally(
        self,
        task_id: str,
        dist_matrix: List[List[float]],
        prefixes: List[List[int]],
    ) -> Dict[str, Any]:
        # Evento interno: a particao nao foi concluida por nenhum worker.
        self.clock.tick(f"PARTICAO_LOCAL_{task_id}")
        result = solve_tsp_branch_and_bound(
            dist_matrix=dist_matrix,
            prefixes=prefixes,
            best_known_cost=float("inf"),
        )
        print(f"[*] Particao {task_id} resolvida no coordenador. Custo: {result['best_cost']}")
        return {
            "worker_id": self.node_id,
            "task_id": task_id,
            "best_cost": result["best_cost"],
            "best_route": result["best_route"],
            "evaluated_paths": result["evaluated_paths"],
            "pruned_branches": result["pruned_branches"],
            "execution_time_sec": result["execution_time_sec"],
            "local_fallback": True,
        }

    def solve_distributed(
        self,
        num_cities: int = 11,
        seed: int = 42,
        prefix_depth: int = 2,
        benchmark_sequential: bool = True,
        task_timeout: float = 120.0,
        crash_urls: Optional[List[str]] = None,
        save_plot: Optional[str] = None,
    ) -> Dict[str, Any]:
        # Evento local: comecando a rodar
        self.clock.tick("INICIALIZA_GERACAO_PROBLEMA")

        print("\n" + "=" * 70)
        print(f"  RESOLVENDO TSP DE FORMA DISTRIBUIDA ({num_cities} CIDADES)")
        print("=" * 70)

        # 0. Verifica quais workers realmente responderam ao health check.
        # Ausencia aqui nao conta como failure_detected: a particao nem sai.
        worker_health = self.check_workers()
        active_workers = [url for url, ok, _ in worker_health if ok]
        if active_workers and len(active_workers) < len(self.worker_urls):
            print(f"[!] AVISO: Apenas {len(active_workers)} de {len(self.worker_urls)} workers responderam. Distribuindo tarefas entre os ativos.")
        if not active_workers:
            print("[!] Nenhum worker respondeu ao /health. As particoes serao resolvidas no coordenador.")

        # 1. Gera cidades e matriz de distancia
        cities = generate_tsp_instance(num_cities=num_cities, seed=seed)
        dist_matrix = compute_distance_matrix(cities)

        # 2. Roda sequencial primeiro pra gente ter a referencia do speedup
        seq_result = None
        if benchmark_sequential:
            print("[*] Rodando teste sequencial de referencia em 1 no so...")
            self.clock.tick("INICIO_BENCHMARK_SEQUENCIAL")
            seq_result = solve_tsp_sequential(dist_matrix, prefix_depth=prefix_depth)
            self.clock.tick("FIM_BENCHMARK_SEQUENCIAL")
            print(f"    -> Custo sequencial: {seq_result['best_cost']}")
            print(f"    -> Tempo sequencial: {seq_result['execution_time_sec']}s")

        # 3. Gera os prefixos. Sem worker vivo, um unico lote local.
        prefixes = generate_subproblems(num_cities=num_cities, prefix_depth=prefix_depth)
        print(f"[*] Dividiu a busca em {len(prefixes)} prefixos (profundidade {prefix_depth}).")

        crash_set = set(crash_urls or [])
        worker_results: List[Dict[str, Any]] = []
        global_best_cost = float("inf")
        global_best_route = None
        total_eval_paths = 0
        total_pruned = 0
        failure_detected = 0
        reassignments = 0
        reassignment_attempts = 0
        local_fallback_partitions = 0
        failed_workers: List[str] = []

        def absorb(res: Dict[str, Any]) -> None:
            nonlocal global_best_cost, global_best_route, total_eval_paths, total_pruned
            worker_results.append(res)
            total_eval_paths += res.get("evaluated_paths", 0)
            total_pruned += res.get("pruned_branches", 0)
            cost = res.get("best_cost")
            if cost is not None and cost < global_best_cost:
                global_best_cost = cost
                global_best_route = res.get("best_route")

        def mark_failed(url: str) -> None:
            if url not in failed_workers:
                failed_workers.append(url)

        dist_start_time = time.perf_counter()
        self.clock.tick("DISPARO_TAREFAS_INICIO")

        if not active_workers:
            local_res = self._solve_partition_locally("all", dist_matrix, prefixes)
            local_fallback_partitions += 1
            absorb(local_res)
            num_workers = 0
            partitions_expected = 1
        else:
            num_workers = len(active_workers)
            partitions = partition_tasks(prefixes, num_partitions=num_workers)
            partitions_expected = len(partitions)
            live = list(active_workers)
            pending: List[Dict[str, Any]] = []

            print(f"[*] Repartindo entre {num_workers} workers ativos:")
            for i, url in enumerate(active_workers):
                print(f"    - Worker {i + 1} ({url}): {len(partitions[i])} prefixos de rota")

            # Onda 1: um lote por worker vivo.
            with ThreadPoolExecutor(max_workers=num_workers) as executor:
                future_to_task = {}
                for idx, worker_url in enumerate(active_workers):
                    task_id = f"batch_{idx + 1}"
                    task_prefixes = partitions[idx]
                    future = executor.submit(
                        self._dispatch_task_to_worker,
                        worker_url,
                        task_id,
                        dist_matrix,
                        task_prefixes,
                        global_best_cost,
                        task_timeout,
                        worker_url in crash_set,
                    )
                    future_to_task[future] = (task_id, worker_url, task_prefixes)

                for future in as_completed(future_to_task):
                    task_id, worker_url, task_prefixes = future_to_task[future]
                    try:
                        absorb(future.result())
                    except Exception as e:
                        failure_detected += 1
                        mark_failed(worker_url)
                        if worker_url in live:
                            live.remove(worker_url)
                        pending.append({
                            "task_id": task_id,
                            "prefixes": task_prefixes,
                            "failed_url": worker_url,
                        })
                        print(f"[!] Falha em {task_id} ({worker_url}): {e}")

            # Onda 2: uma reatribuicao por particao. Se falhar de novo, roda local.
            for item in pending:
                destino = reassign_or_local(live, item["failed_url"])
                recovered = False
                if destino is not None:
                    reassignment_attempts += 1
                    retry_id = f"{item['task_id']}_retry"
                    print(f"[*] Reatribuindo {item['task_id']} para {destino}")
                    try:
                        res = self._dispatch_task_to_worker(
                            worker_url=destino,
                            task_id=retry_id,
                            dist_matrix=dist_matrix,
                            prefixes=item["prefixes"],
                            best_known_cost=global_best_cost,
                            task_timeout=task_timeout,
                            crash_before_compute=False,
                        )
                        reassignments += 1
                        absorb(res)
                        recovered = True
                    except Exception as e:
                        failure_detected += 1
                        mark_failed(destino)
                        if destino in live:
                            live.remove(destino)
                        print(f"[!] Reatribuicao de {item['task_id']} falhou ({destino}): {e}")
                if not recovered:
                    local_res = self._solve_partition_locally(
                        item["task_id"], dist_matrix, item["prefixes"]
                    )
                    local_fallback_partitions += 1
                    absorb(local_res)

        if len(worker_results) != partitions_expected:
            raise RuntimeError(
                f"Particoes incompletas: {len(worker_results)} de {partitions_expected}. "
                "Resultado parcial nao sera publicado."
            )
        if global_best_cost == float("inf"):
            raise RuntimeError("Nenhuma particao devolveu um custo.")

        dist_elapsed = time.perf_counter() - dist_start_time
        self.clock.tick("AGREGACAO_RESULTADOS_FIM")

        if save_plot and global_best_route:
            plot_ok = save_tsp_plot(cities, global_best_route, save_plot)
            if plot_ok:
                print(f"[*] Grafico do circuito salvo em: {save_plot}")

        # 5. Calcula as metricas de speedup e eficiencia
        speedup = None
        efficiency = None
        if seq_result and dist_elapsed > 0:
            speedup = round(seq_result["execution_time_sec"] / dist_elapsed, 2)
            if num_workers > 0:
                efficiency = round(speedup / num_workers, 2)

        rounded_cost = round(global_best_cost, 4)
        if seq_result is None:
            cost_matches_sequential = None
        elif seq_result.get("best_cost") is None:
            cost_matches_sequential = False
        else:
            cost_matches_sequential = round(abs(seq_result["best_cost"] - rounded_cost), 4) == 0

        summary = {
            "num_cities": num_cities,
            "seed": seed,
            "prefix_depth": prefix_depth,
            "num_workers": num_workers,
            "global_best_cost": rounded_cost,
            "global_best_route": global_best_route,
            "distributed_time_sec": round(dist_elapsed, 4),
            "sequential_time_sec": seq_result["execution_time_sec"] if seq_result else None,
            "speedup": speedup,
            "efficiency": efficiency,
            "total_evaluated_paths": total_eval_paths,
            "total_pruned_branches": total_pruned,
            "final_lamport_clock": self.clock.get_time(),
            "worker_details": worker_results,
            "lamport_history": self.clock.get_history(),
            "failure_detected": failure_detected,
            "reassignments": reassignments,
            "local_fallback_partitions": local_fallback_partitions,
            "failed_workers": failed_workers,
            "recovery_mode": recovery_mode_of(
                reassignments, local_fallback_partitions, reassignment_attempts
            ),
            "cost_matches_sequential": cost_matches_sequential,
            "partitions_completed": len(worker_results),
            "partitions_expected": partitions_expected,
        }

        self.last_solution = summary
        self._print_summary(summary)
        return summary

    # Mostra o relatorio final no console
    def _print_summary(self, s: Dict[str, Any]):
        print("\n" + "=" * 70)
        print("                 RELATORIO FINAL DE EXECUCAO")
        print("=" * 70)
        print(f" Instancia TSP: {s['num_cities']} cidades | Seed: {s['seed']}")
        print(f" Melhor Custo Achado: {s['global_best_cost']}")
        print(f" Melhor Rota: {s['global_best_route']}")
        print(f" Caminhos Avaliados: {s['total_evaluated_paths']:,} | Podas Feitas: {s['total_pruned_branches']:,}")
        print("-" * 70)
        print(f" Tempo Distribuido: {s['distributed_time_sec']}s ({s['num_workers']} workers)")
        if s["sequential_time_sec"]:
            print(f" Tempo Sequencial:  {s['sequential_time_sec']}s (1 no local)")
            print(f" Speedup (T_seq / T_dist): {s['speedup']}x")
            if s["efficiency"] is not None:
                print(f" Eficiencia (Speedup / Workers): {s['efficiency'] * 100:.1f}%")
            print(f" Custo confere com o sequencial: {s['cost_matches_sequential']}")
        print("-" * 70)
        print(f" Falhas de despacho: {s['failure_detected']} | Reatribuicoes: {s['reassignments']} | Fallback local: {s['local_fallback_partitions']}")
        print(f" Recuperacao: {s['recovery_mode']} | Particoes: {s['partitions_completed']}/{s['partitions_expected']}")
        if s["failed_workers"]:
            print(f" Workers que falharam: {', '.join(s['failed_workers'])}")
        print(f" Relogio Lamport Final: {s['final_lamport_clock']}")
        print("=" * 70 + "\n")


# Handler se a gente quiser deixar o proprio coordenador rodando como servidor HTTP
def make_coordinator_handler(coordinator: Coordinator):
    class CoordinatorHTTPHandler(BaseHTTPRequestHandler):

        def log_message(self, format, *args):
            print(f"[coordinator-web] {self.address_string()} - {format % args}")

        def do_GET(self):
            if self.path in ("/status", "/health", "/"):
                coordinator.clock.tick("WEB_STATUS_CHECK")
                worker_statuses = coordinator.check_workers()
                data = {
                    "node_id": coordinator.node_id,
                    "lamport_clock": coordinator.clock.get_time(),
                    "configured_workers": coordinator.worker_urls,
                    "workers_alive": [url for url, ok, _ in worker_statuses if ok],
                    "last_solution": coordinator.last_solution,
                }
                send_json_response(self, 200, data)
            elif self.path == "/history":
                send_json_response(self, 200, {"history": coordinator.clock.get_history()})
            else:
                send_json_response(self, 404, {"error": "Rota nao encontrada"})

        def do_POST(self):
            if self.path == "/solve":
                payload = parse_json_request(self) or {}
                num_cities = int(payload.get("num_cities", 11))
                seed = int(payload.get("seed", 42))
                prefix_depth = int(payload.get("prefix_depth", 2))
                benchmark_seq = bool(payload.get("benchmark_sequential", True))
                task_timeout = float(payload.get("task_timeout", 120.0))

                res = coordinator.solve_distributed(
                    num_cities=num_cities,
                    seed=seed,
                    prefix_depth=prefix_depth,
                    benchmark_sequential=benchmark_seq,
                    task_timeout=task_timeout,
                )
                send_json_response(self, 200, res)
            else:
                send_json_response(self, 404, {"error": "Rota nao encontrada"})

    return CoordinatorHTTPHandler


def run_coordinator_service(coordinator: Coordinator, host: str = "0.0.0.0", port: int = 8000):
    handler_class = make_coordinator_handler(coordinator)
    server = ThreadingHTTPServer((host, port), handler_class)
    print(f"[*] Coordenador Web iniciado em http://{host}:{port}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nFechando coordenador...")
    finally:
        server.server_close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Coordenador do TSP distribuido.")
    parser.add_argument("--workers", nargs="+", default=["http://127.0.0.1:8001", "http://127.0.0.1:8002"], help="URLs dos workers")
    parser.add_argument("--cities", type=int, default=11, help="Quantidade de cidades do TSP")
    parser.add_argument("--seed", type=int, default=42, help="Seed deterministica")
    parser.add_argument("--depth", type=int, default=2, help="Profundidade do particionamento")
    parser.add_argument("--no-seq", action="store_true", help="Nao rodar o benchmark sequencial")
    parser.add_argument("--task-timeout", type=float, default=120.0, help="Timeout de cada POST /task, em segundos")
    parser.add_argument("--serve", action="store_true", help="Iniciar como servidor web")
    parser.add_argument("--port", type=int, default=8000, help="Porta web")
    parser.add_argument("--plot", action="store_true", help="Grava a rota em resultados/rota_otima.png")
    args = parser.parse_args()

    coord = Coordinator(worker_urls=args.workers)

    if args.serve:
        run_coordinator_service(coord, port=args.port)
    else:
        coord.solve_distributed(
            num_cities=args.cities,
            seed=args.seed,
            prefix_depth=args.depth,
            benchmark_sequential=not args.no_seq,
            task_timeout=args.task_timeout,
            save_plot="resultados/rota_otima.png" if args.plot else None,
        )
