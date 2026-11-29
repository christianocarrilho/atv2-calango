# atv2-calango · Airflow distribuído (Atividade 02)

Captura de `users`, `products` e `carts` da FakeStore API com Airflow 2.10.3 + CeleryExecutor,
workers fixos e dinâmicos, e um controlador de escala automática de 1 a 5 workers.
Plano: [docs/implementacao/plano-final-atividade-02.md](docs/implementacao/plano-final-atividade-02.md).

```text
airflow-scheduler/   núcleo (postgres, redis, airflow-init, scheduler, webserver, flower) + DAG + SQL
airflow-workers/     docker-compose-workers.yaml (3 fixos) e docker-compose-workers-dynamic.yaml (replicável)
autoscaler/          controlador.py (escala automática e --remover)
scripts/             disparar_pico.py (N runs simultâneas via API REST)
docs/relatorio/      relatório e evidências dos ensaios
```

## Preparação

Pare o ambiente da Aula 4 (mesmas portas 8080 e 5555). Crie os `.env` a partir dos exemplos,
com os mesmos `FERNET_KEY`, `SECRET_KEY` e conexão nos dois. A senha do admin deve começar com
letra ou número: uma senha iniciada por `-` é lida como opção pelo `airflow users create` do `airflow-init`.

```bash
cp airflow-scheduler/.env.example airflow-scheduler/.env
```

```bash
cp airflow-workers/.env.example airflow-workers/.env
```

UI: http://127.0.0.1:8080 (admin do `.env`) · Flower: http://127.0.0.1:5555

## Etapas

```bash
cd airflow-scheduler && docker compose -f docker-compose-scheduler.yaml up -d && docker compose -f docker-compose-scheduler.yaml ps -a
```

Despausar a DAG `captura_fakestore` na UI. Depois, em `airflow-workers/`:

| Etapa | Comando |
|---|---|
| 3 fixos | `docker compose -f docker-compose-workers.yaml up -d` e disparar a DAG com `{"tempo_processamento_s": 20}` |
| Destruir | `docker compose -f docker-compose-workers.yaml down` |
| Dinâmico 5 | `docker compose -f docker-compose-workers-dynamic.yaml up -d --scale airflow-worker=5` |
| Reduzir para 2 | `docker compose -f docker-compose-workers-dynamic.yaml up -d --no-recreate --scale airflow-worker=2` |
| Remoção com task ativa | `python3 autoscaler/controlador.py --remover <container>` (na raiz) |
| Escala automática | `python3 autoscaler/controlador.py` (na raiz, com 1 réplica) |
| Pico | `python3 scripts/disparar_pico.py --runs 5 --tempo 20` (na raiz, longe da virada da hora) |

O controlador grava cada ciclo em `autoscaler/controlador.log`.
