# Atividade 02 · Airflow Distribuído · Calango Investimentos

**Aluno:** Christiano Henrique Carrilho Lopes da Silva · **Código de pessoa:** 1691353 · **Matrícula:** 262987

> Rascunho com as saídas de terminal dos ensaios de 29/11/2026 (pasta `evidencias/`).
> Os prints de UI (Flower, Graph, Gantt, Grid, XCom) entram nos marcadores **[PRINT]**.
> Horários em America/Sao_Paulo.

## 1. Arquitetura e versões

- **Núcleo (Máquina 1)**, projeto `calango-scheduler`: PostgreSQL 13 (metadados do Airflow e banco `calango`), Redis 7.2 (broker), `airflow-init`, scheduler, webserver e Flower. Cria a rede `calango-scheduler_airflow-net`.
- **Workers (Máquina 2)**, projeto `calango-workers`: 3 workers fixos (`worker-1..3`) ou um serviço `airflow-worker` replicável. Usam a rede do núcleo como externa.
- **Controlador de escala** no host: `autoscaler/controlador.py`, Python padrão + Docker CLI.
- Imagem `apache/airflow:2.10.3` (provider Celery 3.8.3), sem build próprio.

Configuração dos workers (bloco `x-worker-common`): `worker_concurrency=1`, `prefetch_multiplier=1`, `task_acks_late=True` (conferido com `airflow config get-value celery task_acks_late` → `True`), `DUMB_INIT_SETSID=0` (warm shutdown no `SIGTERM`), `stop_grace_period: 3m`, `restart: unless-stopped`, `hostname_callable=socket.gethostname`.

DAG `captura_fakestore`: TaskFlow, três capturas independentes → `consolidar`, XCom via `return` com `{"recurso", "registros", "worker"}`, `start_date` em `America/Sao_Paulo`, `catchup=False`, `@hourly`, `max_active_runs=5`, `retries=0`, `execution_timeout=2 min`, parâmetro `tempo_processamento_s`. Gravação com `INSERT … ON CONFLICT (id) DO UPDATE`.

## 2. Carregamento do núcleo e dos workers

`evidencias/01-nucleo-ps.txt`: `airflow-init` em `Exited (0)`, demais serviços `healthy`, webserver e Flower só em `127.0.0.1`.

`evidencias/02-workers-fixos-ps.txt`: `calango-worker-1..3` em execução.

**[PRINT]** terminal do núcleo · terminal dos workers

## 3. Três workers fixos

Run `etapa1_3_fixos` com `tempo_processamento_s=20` (`evidencias/03-fixos-distribuicao.txt`):

| Task | Worker | Início | Fim | Tentativa |
|---|---|---|---|---|
| capturar_products | worker-1 | 13:37:03 | 13:37:23 | 1 |
| capturar_carts | worker-2 | 13:37:03 | 13:37:24 | 1 |
| capturar_users | worker-3 | 13:37:03 | 13:37:24 | 1 |
| consolidar | worker-1 | 13:37:24 | 13:37:24 | 1 |

XCom de `consolidar`: `{'total_registros': 37, 'distribuicao': {'users': 'worker-3', 'products': 'worker-1', 'carts': 'worker-2'}}`. Banco: `users` 10, `products` 20, `carts` 7. `celery inspect ping`: 3 nós online.

**[PRINT]** Flower com 3 online · Graph · Gantt com as 3 capturas sobrepostas · aba XCom

## 4. Destruição dos workers

`docker compose -f docker-compose-workers.yaml down` removeu os 3 containers; `docker ps -a --filter label=com.docker.compose.project=calango-workers` vazio; núcleo inteiro `healthy`; `celery inspect ping` sem resposta (`evidencias/04-destruir-workers.txt`).

**[PRINT]** terminal · Flower com 3 Offline

## 5. Workers dinâmicos: 5 → 2 sem derrubar serviços

`up -d --scale airflow-worker=5`: 5 réplicas `healthy`, 5 nós no Celery. O hostname de cada réplica é o ID curto do container e coincide com o `hostname` da task (`evidencias/05-dinamico-5.txt`). Run `etapa3_dinamico_5`: capturas em `da844779e96e`, `e487da6f0fa8` e `666747ac7259`.

`up -d --no-recreate --scale airflow-worker=2` (`evidencias/06-reduzir-para-2.txt`): núcleo e réplicas 1 e 2 com os mesmos IDs e uptime antes e depois; réplicas 3, 4 e 5 removidas; 2 nós online.

**[PRINT]** Flower com 5 online · Flower com 2 online

## 6. Remoção com task em execução

Com 2 réplicas, run `etapa5_remocao_task_ativa` (20 s). A consulta batch mostrou `capturar_carts` `running` em `da844779e96e`, `capturar_products` `running` em `e487da6f0fa8` e `capturar_users` `queued`. Em seguida: `python3 autoscaler/controlador.py --remover da844779e96e` (`evidencias/07-remocao-task-ativa.txt`).

| Evento | Horário |
|---|---|
| Início de `capturar_carts` em `da844779e96e` | 13:40:33 |
| Parada solicitada (`docker stop --timeout 180`) com a task `running` | 13:40:42 |
| `capturar_carts` marcada SUCCESS, tentativa 1 | 13:40:55 |
| Container saiu com código 0 e foi removido | 13:40:57 |
| `capturar_users` (que estava na fila) executada em `e487da6f0fa8` | 13:40:54–13:41:15 |
| Run em `success` | 13:41:15 |

Sequência (São Paulo): parada pedida às **13:40:42**, captura concluída às **13:40:55**, container saiu com código 0 às **13:40:57**. Na saída bruta em `evidencias/07-remocao-task-ativa.txt`, o log do controlador está no fuso do host (UTC-4), uma hora atrás; os horários acima já estão convertidos. O warm shutdown do Celery esperou a task terminar antes de o container sair. Nenhuma task falhou ou foi repetida.

**[PRINT]** terminal do `--remover` · Graph da run

## 7. Escala automática

**Sinal:** demanda = task instances `queued` + `running` na fila `default`, pelo endpoint batch `POST /api/v1/dags/~/dagRuns/~/taskInstances/list` (`page_limit=100`, usa `total_entries`). `queued` é o atraso; `running` é capacidade ocupada. **Meta** = `min(5, max(1, ceil(demanda / 1)))`, a fórmula do chart Helm oficial com KEDA. **Atual** = réplicas `created`/`running`/`restarting` do serviço no Docker. O Flower não entra na decisão.

**Regras (ciclo de 5 s):**
- `meta > atual`: sobe na hora com `docker compose up -d --no-recreate --scale airflow-worker=<meta>`.
- `meta < atual` por 30 s seguidos: reconsulta e remove **uma** réplica ociosa (que não tenha task `running`), de número mais alto, com `docker stop --timeout 180` → `docker wait` → `docker rm` só se o código for 0. Reinicia a janela e repete até a meta.
- Amostra incompleta, hostname de task sem réplica ou nenhuma réplica ociosa: adia a descida (o hostname desconhecido vai para o log).
- Erro de API ou Docker: registra e zera a janela. Falha na parada/remoção: encerra o controlador e preserva o container.
- Limitação aceita: enquanto uma parada espera uma task (até 180 s), não há subida.

**Alternativas consideradas**

| Alternativa | Por que não |
|---|---|
| `--scale` manual | Depende de operador; o enunciado pede sem intervenção. |
| `celery worker --autoscale` | Ajusta processos dentro de um worker, não a quantidade de workers. |
| CPU / Kubernetes HPA | A captura é I/O e espera: a fila cresce sem a CPU subir. |
| Só o tamanho da fila no Redis | Ignora as tasks em execução e acopla ao formato interno do Kombu. |
| Reduzir com `--scale` menor | O Compose remove as réplicas de número mais alto, ocupadas ou não. |
| `docker stop` sem limite | Uma task travada prenderia o controlador. |
| Controlador em container com o socket do Docker | Acesso equivalente a root, sem ganho para a atividade. |
| KEDA + Kubernetes | Referência de produção com a mesma fórmula, mas troca a plataforma da disciplina. |

## 8. Pico (Black Friday)

Início: 1 réplica (`e487da6f0fa8`), controlador ligado. `python3 scripts/disparar_pico.py --runs 5 --tempo 20` às 13:41:45 criou 5 runs simultâneas (`evidencias/08-pico-*.txt`, `08-pico-controlador.log`).

Log do controlador (linhas de ação):

```text
13:41:49 queued=11 running=1 total=12 meta=5 atual=1 | subiu 1 -> 5 | containers: 4681410b51f7,db3c9bf05f21,13ebf7a6a26b,54a8ca6d1b76
13:41:54 queued=14 running=1 total=15 meta=5 atual=5 | manter
13:41:59 queued=10 running=5 total=15 meta=5 atual=5 | manter
13:42:51 queued=0 running=4 total=4 meta=4 atual=5 | excedente há 0/30 s
13:43:23 desceu 5 -> 4 (removido calango-workers-airflow-worker-5 / 54a8ca6d1b76)
13:44:02 desceu 4 -> 3 (removido calango-workers-airflow-worker-4 / 13ebf7a6a26b)
13:44:40 desceu 3 -> 2 (removido calango-workers-airflow-worker-3 / db3c9bf05f21)
13:45:18 desceu 2 -> 1 (removido calango-workers-airflow-worker-2 / 4681410b51f7)
```

- Subida 1 → 5 em 4 s após o disparo; as 4 réplicas novas ficaram `healthy` e online no Celery em cerca de 15 s e passaram a executar capturas às 13:41:57, com 10 tasks ainda `queued`.
- As 5 runs terminaram em `success` entre 13:42:49 e 13:43:00 (cerca de 1 min 15 s para 15 capturas de 20 s, 3 ondas).
- Descida 5 → 1 entre 13:43:23 e 13:45:18, uma réplica por janela de 30 s, cada parada com código 0.

**Distribuição** (todas as tasks em `success`, tentativa 1):

| Worker | Origem | Capturas | Consolidações |
|---|---|---|---|
| e487da6f0fa8 | réplica inicial | 3 | 3 |
| 4681410b51f7 | criada no pico | 3 | 0 |
| db3c9bf05f21 | criada no pico | 3 | 0 |
| 13ebf7a6a26b | criada no pico | 3 | 1 |
| 54a8ca6d1b76 | criada no pico | 3 | 1 |

**[PRINT]** Flower com 1 online (início) · Flower com 5 online · Grid com as 5 runs · Graph de uma run · Flower com 1 online (fim) · terminal do controlador
