# comp_distribuida_TP

Trabalho pratico de computacao distribuida. TSP mestre-trabalhador com HTTP/JSON, relogio de Lamport, tratamento de falha por reatribuicao ou execucao local no coordenador, e comparacao de desempenho com a execucao em um no.

## Executar

Os comandos abaixo partem da raiz do repositorio.

```bash
python tests/test_system.py
python tests/test_fault_tolerance.py
python run_local.py --cities 12
python run_multiprocess.py
python run_benchmark.py
python run_fault_experiment.py
```

`run_local.py` sobe um processo por worker e imprime a linha do tempo de Lamport. `run_multiprocess.py`, `run_benchmark.py` e `run_fault_experiment.py` tambem sobem um processo por worker.

Corrida curta da bateria:

```bash
python run_benchmark.py --cities 11 --workers 1 2 --repeats 1
```

Workers em maquinas da rede local:

```bash
python src/worker.py --id worker-1 --host 0.0.0.0 --port 8001
python src/coordinator.py --workers http://IP1:8001 http://IP2:8002 --cities 12
```

`run_fault_experiment.py` liga `ALLOW_CRASH=1` so nos workers do cenario de queda. A bateria de desempenho nao define essa variavel.

Os numeros da analise ficam em `resultados/`.
