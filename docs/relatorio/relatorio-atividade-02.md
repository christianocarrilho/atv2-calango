# Atividade 02 · Airflow Distribuído · Calango Investimentos

**Aluno:** Christiano Henrique Carrilho Lopes da Silva · **Código de pessoa:** 1691353 · **Matrícula:** 262987

Execução completa em 05/12/2026, das 13:34 às 13:46 (America/Sao_Paulo), num ambiente limpo: volume do PostgreSQL recriado, sem runs anteriores. Todos os horários deste relatório estão em America/Sao_Paulo (UTC-3).

**Como as evidências foram produzidas.** Os prints do Airflow e do Flower foram capturados durante cada etapa, com o Google Chrome em modo headless (Playwright). O login no Airflow usou o admin local do `airflow-scheduler/.env`, e a senha não aparece em nenhum print, log ou arquivo. As imagens de terminal foram **geradas a partir da saída real de cada comando**: cada comando rodou no zsh do host, e a saída foi gravada com o horário e o `$ comando` no cabeçalho, depois desenhada como uma janela de terminal. A captura direta da janela do Terminal não foi possível porque o macOS negou a gravação de tela (`screencapture`: *could not create image from window*). As saídas brutas estão em `evidencias-final/`, com o mesmo nome dos prints. Nos comandos, `airflow_api` é um atalho local que chama a API REST do Airflow (`http://127.0.0.1:8080/api/v1`) com o mesmo admin do `.env`.

As evidências dos ensaios de 29/11/2026 continuam em `evidencias/` (saídas do primeiro ensaio) e em `ensaio-duas-horas/` (carga sustentada por duas horas).

## 1. Arquitetura e versões

- **Núcleo (Máquina 1)**, projeto `calango-scheduler`: PostgreSQL 13 (metadados do Airflow e banco `calango`), Redis 7.2 (broker), `airflow-init`, scheduler, webserver e Flower. Cria a rede `calango-scheduler_airflow-net`. Webserver e Flower publicados só em `127.0.0.1`.
- **Workers (Máquina 2)**, projeto `calango-workers`: 3 workers fixos (`worker-1..3`) em `docker-compose-workers.yaml`, ou um serviço `airflow-worker` replicável em `docker-compose-workers-dynamic.yaml`. Usam a rede do núcleo como externa.
- **Controlador de escala** no host: `autoscaler/controlador.py`, Python padrão + Docker CLI.
- Imagem `apache/airflow:2.10.3` (provider Celery 3.8.3), `CeleryExecutor`, sem build próprio.

Configuração dos workers (bloco comum dos dois arquivos): `worker_concurrency=1`, `prefetch_multiplier=1`, `task_acks_late=True`, `DUMB_INIT_SETSID=0` (o `SIGTERM` chega só ao processo principal do Celery, que faz *warm shutdown*), `stop_grace_period: 3m`, `restart: unless-stopped`, `hostname_callable=socket.gethostname`.

DAG `captura_fakestore`: TaskFlow com três capturas independentes (`capturar_users`, `capturar_products`, `capturar_carts`) → `consolidar`. XCom via `return` com `{"recurso", "registros", "worker"}`. `start_date` com `pendulum` em `America/Sao_Paulo`, `catchup=False`, `schedule="@hourly"`, `max_active_runs=5`, `execution_timeout=2 min` e parâmetro `tempo_processamento_s`. Gravação no banco `calango` com `INSERT … ON CONFLICT (id) DO UPDATE`.

**`retries=0` é intencional.** Sem novas tentativas, qualquer perda de trabalho durante a escala apareceria como task em `failed`. Todas as tasks deste relatório terminaram em `success` na tentativa 1, sem reexecução.

**Fonte da distribuição.** Quem executou cada task vem do Airflow: coluna `hostname` da task instance e XCom das capturas. Os contadores do Flower são só evidência visual de workers online e podem divergir. No print do pico, por exemplo, o worker `efc9b2383e64`, removido na etapa 7, aparece `Offline` com `Active 1`, embora o Airflow registre a task dele concluída.

## 2. Preparo do ambiente

**Objetivo:** partir de um ambiente sem containers, volumes ou logs do Calango.

**Comandos:** `down` dos dois projetos de workers e `down -v` do núcleo. Antes, o volume `calango-scheduler_calango-postgres-db` foi copiado para um arquivo `.tgz` e a pasta `airflow-scheduler/logs` foi movida para um backup fora do repositório.

![Preparo do ambiente](prints/00-preparo.png)

**Resultado:** volume removido, nenhum volume Calango restante e portas 8080/5555 livres às 13:34:17.

## 3. Etapa 1 · Carregamento do núcleo

**Objetivo:** subir PostgreSQL, Redis, inicialização, scheduler, webserver e Flower, separados dos workers.

**Comandos:** `docker compose -f airflow-scheduler/docker-compose-scheduler.yaml up -d` e `ps -a`.

![Subida do núcleo](prints/01-nucleo-up.png)

![ps -a do núcleo](prints/01-nucleo-ps.png)

**Resultado:** às 13:34:52, `calango-airflow-init` em `Exited (0)` e os outros cinco serviços `healthy`. Webserver em `127.0.0.1:8080` e Flower em `127.0.0.1:5555`.

## 4. Etapa 2 · Carregamento dos 3 workers fixos

**Objetivo:** subir os três workers Celery fixos em um projeto separado do núcleo.

**Comandos:** `docker compose -f airflow-workers/docker-compose-workers.yaml up -d` e `ps`. Depois, conferência da configuração no `worker-1` e `celery inspect ping`.

![Subida dos workers fixos](prints/02-workers-fixos-up.png)

![ps dos workers fixos](prints/02-workers-fixos-ps.png)

![Configuração do worker-1 e ping](prints/02-task-acks-late.png)

![Flower com 3 workers online](prints/02-flower-3-online.png)

**Resultado:** `calango-worker-1..3` `healthy` às 13:35:15, com hostnames `worker-1..3`. No `worker-1`, `task_acks_late` = `True` e `worker_concurrency` = `1`. `celery inspect ping`: 3 nós online. Flower às 13:35:28 com os 3 workers `Online`.

## 5. Etapa 3 · Run manual com 3 workers fixos

**Objetivo:** executar a DAG com as três capturas em paralelo, cada uma num worker, e gravar no banco.

**Comandos:** `airflow dags unpause captura_fakestore` e `airflow dags trigger captura_fakestore -r etapa1_3_fixos -c '{"tempo_processamento_s": 20}'`, no container do webserver.

![Despausa e disparo](prints/03-disparo.png)

**Run agendada criada ao despausar.** Às 13:35:45, ao despausar a DAG, o scheduler criou a run `scheduled__2026-12-05T15:00:00+00:00` (intervalo 12:00–13:00 de São Paulo), o comportamento de `catchup=False` para o intervalo mais recente. Ela rodou com o padrão `tempo_processamento_s=0` entre 13:35:47 e 13:36:13, em `success`, junto com a run manual. Por isso `capturar_users` da run manual esperou o `worker-1` liberar e começou às 13:36:00, 10 s depois das outras duas.

![Graph da run etapa1_3_fixos](prints/03-airflow-graph.png)

![Gantt com as 3 capturas sobrepostas](prints/03-airflow-gantt.png)

![XCom do consolidar](prints/03-airflow-xcom-consolidar.png)

![Grid da DAG](prints/03-airflow-grid.png)

![Contagem nas tabelas e task instances](prints/03-banco-e-tasks.png)

| Task (run `etapa1_3_fixos`) | Worker | Início | Fim | Tentativa |
|---|---|---|---|---|
| capturar_carts | worker-2 | 13:35:50 | 13:36:14 | 1 |
| capturar_products | worker-3 | 13:35:50 | 13:36:12 | 1 |
| capturar_users | worker-1 | 13:36:00 | 13:36:21 | 1 |
| consolidar | worker-3 | 13:36:22 | 13:36:22 | 1 |

**Resultado:** run em `success` (13:35:48–13:36:22). As três capturas rodaram ao mesmo tempo entre 13:36:00 e 13:36:12, cada uma em um worker diferente. XCom de `consolidar`: `distribuicao = {carts: worker-2, products: worker-3, users: worker-1}` e `total_registros = 37`. Banco `calango`: `users` 10, `products` 20, `carts` 7 linhas. Somando as tabelas, são 37 linhas, sem duplicatas entre as duas runs. A coluna `run_id` guarda a última run que gravou cada linha.

## 6. Etapa 4 · Parar e destruir os workers fixos

**Objetivo:** remover os 3 workers mantendo o núcleo de pé.

**Comandos:** `docker compose -f airflow-workers/docker-compose-workers.yaml down`, `docker ps -a --filter label=com.docker.compose.project=calango-workers` e `ps` do núcleo.

![Destruição dos workers](prints/04-destruir-workers.png)

![Flower com os 3 workers Offline](prints/04-flower-3-offline.png)

**Resultado:** às 13:37:18, os 3 containers estavam removidos, o filtro do projeto `calango-workers` voltou vazio e o núcleo seguia `healthy`. `celery inspect ping` não teve resposta. Flower com `worker-1..3` `Offline`.

## 7. Etapa 5 · Workers dinâmicos subindo com 5

**Objetivo:** subir o serviço replicável com 5 réplicas e mostrar a distribuição entre elas.

**Comandos:** `docker compose -f airflow-workers/docker-compose-workers-dynamic.yaml up -d --scale airflow-worker=5`, `ps`, hostnames via `docker inspect` e `ping`. Depois, `airflow dags trigger captura_fakestore -r etapa3_dinamico_5 -c '{"tempo_processamento_s": 20}'`.

![Subida dinâmica com 5](prints/05-dinamico-up.png)

![ps, hostnames e ping das 5 réplicas](prints/05-dinamico-ps.png)

![Flower com 5 online](prints/05-flower-5-online.png)

![Disparo da run etapa3_dinamico_5](prints/05-disparo.png)

![Graph da run etapa3_dinamico_5](prints/05-airflow-graph.png)

![Distribuição por hostname](prints/05-distribuicao.png)

**Resultado:** 5 réplicas `healthy` às 13:37:49. O hostname de cada réplica é o ID curto do container: `af261fd3ea52`, `efc9b2383e64`, `a805d9fc3f45`, `9d79192962cb` e `fc2ad8984d8a`. Ping: 5 nós online. Run `etapa3_dinamico_5` em `success` (13:38:05–13:38:30): `capturar_products` em `fc2ad8984d8a`, `capturar_carts` em `a805d9fc3f45`, `capturar_users` em `9d79192962cb` e `consolidar` em `efc9b2383e64`, todas na tentativa 1.

## 8. Etapa 6 · Reduzir de 5 para 2 sem derrubar serviços

**Objetivo:** reduzir para 2 réplicas com a DAG ociosa e o controlador desligado, sem recriar o núcleo nem as réplicas mantidas.

**Comandos:** `docker ps --format '{{.ID}} {{.Names}} {{.Status}}'` antes e depois de `docker compose -f airflow-workers/docker-compose-workers-dynamic.yaml up -d --no-recreate --scale airflow-worker=2`.

![Redução para 2 com os mesmos IDs](prints/06-reduzir-para-2.png)

![Flower com 2 online](prints/06-flower-2-online.png)

**Resultado:** às 13:38:46 e às 13:38:49, os mesmos IDs no núcleo (`67984e6b8e93`, `d479e7d6d960`, `368b9c64dfd6`, `f0283b77f037`, `6b2764593a01`, todos `Up 4 minutes`) e nas réplicas 1 e 2 (`af261fd3ea52`, `efc9b2383e64`, `Up About a minute`). O Compose removeu as réplicas 3, 4 e 5. Ping: 2 nós online. Flower com 2 `Online`.

## 9. Etapa 7 · Remoção de uma réplica com task em execução

**Objetivo:** provar que a parada usada pelo controlador não perde a task que a réplica está executando.

**Comandos:** com 2 réplicas, `airflow dags trigger captura_fakestore -r etapa5_remocao_task_ativa -c '{"tempo_processamento_s": 20}'`. Depois, a consulta batch da API (a mesma do controlador) e `python3 autoscaler/controlador.py --remover efc9b2383e64`.

![Disparo da run etapa5_remocao_task_ativa](prints/07-disparo.png)

![Consulta batch com a task running](prints/07-consulta-batch.png)

![Remoção da réplica ocupada](prints/07-remover.png)

![Resultado das tasks](prints/07-tasks-resultado.png)

![Graph da run etapa5_remocao_task_ativa](prints/07-airflow-graph.png)

![Log da task que rodava na réplica removida](prints/07-airflow-log-capturar-carts.png)

| Evento | Horário |
|---|---|
| Início de `capturar_carts` em `efc9b2383e64` e de `capturar_users` em `af261fd3ea52` | 13:39:18 |
| Consulta batch: `capturar_carts` `running` em `efc9b2383e64`, `capturar_products` `queued` | 13:39:21 |
| Parada solicitada (`docker stop --timeout 180`) com a task `running` | 13:39:24 |
| `capturar_carts` concluída em `success`, tentativa 1 | 13:39:42 |
| Container `efc9b2383e64` saiu com código 0 (20,0 s após o pedido) e foi removido | 13:39:44 |
| `capturar_products`, que estava na fila, executada em `af261fd3ea52` | 13:39:41–13:40:03 |
| Run em `success` | 13:40:05 |

**Resultado:** o *warm shutdown* do Celery esperou a captura terminar antes de o container sair. O log da task mostra o worker `efc9b2383e64` gravando 7 registros e retornando às 13:39:42. Nenhuma task falhou ou foi repetida: as 4 tasks terminaram na tentativa 1.

## 10. Escala automática

**Sinal:** demanda = task instances `queued` + `running` na fila `default`, pelo endpoint batch `POST /api/v1/dags/~/dagRuns/~/taskInstances/list` (`page_limit=100`, usando `total_entries`). `queued` é o atraso, e `running` é a capacidade já ocupada. **Meta** = `min(5, max(1, ceil(demanda / 1)))`, a mesma fórmula do chart Helm oficial com KEDA. **Atual** = réplicas `created`, `running` ou `restarting` do serviço no Docker. O Flower não entra na decisão.

**Regras (ciclo de 5 s):**

- `meta > atual`: sobe na hora com `docker compose up -d --no-recreate --scale airflow-worker=<meta>`. As réplicas existentes não são recriadas.
- `meta < atual` por 30 s seguidos: reconsulta a demanda e remove **uma** réplica ociosa (sem task `running`), a de número mais alto, com `docker stop --timeout 180` → `docker wait` → `docker rm`, este último só com código 0.
- A janela de descida reinicia **só depois de uma remoção efetiva**. Se a reconsulta adiar a descida (amostra incompleta, hostname de task sem réplica ou nenhuma réplica ociosa), a janela continua contando e a descida é tentada de novo no ciclo seguinte. O hostname desconhecido vai para o log.
- `meta >= atual` em qualquer ciclo zera a janela. Um erro de API ou do Docker é registrado e também zera a janela. Uma falha na parada ou na remoção encerra o controlador e preserva o container para diagnóstico.
- Limitação aceita: enquanto uma parada espera uma task terminar (até 180 s), não há subida.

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

## 11. Etapa 8 · Pico (Black Friday) com escala automática

**Objetivo:** com 1 réplica e o controlador ligado, criar 5 runs simultâneas de 20 s por captura e observar a capacidade subir no pico e descer depois, sem tasks com falha.

**Comandos:** `docker compose -f airflow-workers/docker-compose-workers-dynamic.yaml up -d --no-recreate --scale airflow-worker=1`, `python3 autoscaler/controlador.py` em um terminal e `python3 scripts/disparar_pico.py --runs 5 --tempo 20` em outro, às 13:40:49, longe da virada da hora.

**Antes do pico**

![Uma réplica antes do pico](prints/08-inicio-1-replica.png)

![Flower com 1 online antes do pico](prints/08-flower-1-online-inicio.png)

![Disparo das 5 runs](prints/08-disparo-pico.png)

**Durante o pico**

![ps com 5 réplicas e fila durante o pico](prints/08-pico-ps-5.png)

![Flower com 5 online no pico](prints/08-flower-5-online-pico.png)

![Grid com as 5 runs em execução](prints/08-airflow-grid-pico.png)

**Depois do pico**

![Grid com as 5 runs em sucesso](prints/08-airflow-grid-fim.png)

![Graph de uma run do pico](prints/08-airflow-graph-pico-01.png)

![Gantt de uma run do pico](prints/08-airflow-gantt-pico-02.png)

![Flower com 1 online depois do pico](prints/08-flower-1-online-fim.png)

![ps com 1 réplica depois do pico](prints/08-pico-ps-fim.png)

![Log do controlador: 1 → 5 → 1](prints/08-controlador-log.png)

![Distribuição por hostname no pico](prints/08-pico-distribuicao.png)

**Linha do tempo (log do controlador)**

| Horário | Evento |
|---|---|
| 13:40:46 | Controlador iniciado com 1 réplica (`af261fd3ea52`) |
| 13:40:49 | 5 runs criadas: `pico__20261205T164049401435__01` a `__05` |
| 13:40:52 | `queued=14 running=1 total=15 meta=5 atual=1` → **subiu 1 → 5** (`84fadcdda790`, `85d0eb2f76e4`, `e32104cbdeeb`, `e83d161e3835`) |
| 13:41:00 | As 4 réplicas novas começam a executar capturas |
| 13:41:02 | `queued=10 running=5`: 5 workers ocupados e fila ainda com 10 tasks |
| 13:41:06 | `ps` com 5 réplicas `healthy`; Flower com 5 online (13:41:09); Grid com 5 runs em execução (13:41:11) |
| 13:41:58–13:42:20 | As 5 runs terminam em `success` |
| 13:41:58 | Primeiro ciclo com capacidade excedente (`meta=4 atual=5`) |
| 13:42:32 | **desceu 5 → 4** (`e83d161e3835`, código 0 após 2,5 s) |
| 13:43:10 | **desceu 4 → 3** (`e32104cbdeeb`, código 0 após 1,9 s) |
| 13:43:48 | **desceu 3 → 2** (`85d0eb2f76e4`, código 0 após 2,2 s) |
| 13:44:26 | **desceu 2 → 1** (`84fadcdda790`, código 0 após 2,0 s) |
| 13:44:43 | `ps` com 1 réplica (`af261fd3ea52`) e 1 nó no ping; Flower com 1 online (13:45:02) |
| 13:46:03 | Controlador interrompido pelo operador |

**Distribuição das 20 tasks do pico** (fonte: Airflow; todas em `success`, tentativa 1)

| Worker | Origem | Capturas | Consolidações |
|---|---|---|---|
| af261fd3ea52 | réplica inicial | 3 | 3 |
| 84fadcdda790 | criada no pico | 3 | 0 |
| 85d0eb2f76e4 | criada no pico | 3 | 2 |
| e32104cbdeeb | criada no pico | 3 | 0 |
| e83d161e3835 | criada no pico | 3 | 0 |

**Resultado:** a capacidade subiu de 1 para 5 três segundos após o disparo e voltou a 1 entre 13:42:32 e 13:44:26, uma réplica por vez, cada parada com código 0. As réplicas criadas no pico executaram 12 das 15 capturas enquanto o log ainda mostrava tasks `queued`. As 15 capturas de 20 s terminaram em cerca de 1 min 30 s, contra pelo menos 5 min (15 × 20 s) que um único worker levaria. O Grid e o Graph mostram as 5 runs sem tasks com falha.

## 12. Runs agendadas durante a sessão

| Run | Origem | Intervalo | Execução | Estado |
|---|---|---|---|---|
| `scheduled__2026-12-05T15:00:00+00:00` | criada ao despausar a DAG (`catchup=False`) | 12:00–13:00 | 13:35:47–13:36:13 | success |
| `scheduled__2026-12-05T16:00:00+00:00` | agendamento `@hourly` | 13:00–14:00 | 14:00:00–14:00:10 | success |

A run das 14:00 rodou depois do fim das etapas, com o controlador já desligado e o ambiente em 1 réplica. As 4 tasks rodaram em `af261fd3ea52` (`tempo_processamento_s=0`), em `success` na tentativa 1.

![Runs agendadas da sessão](prints/09-run-horaria-14h.png)

## 13. Resumo

| Exigência | Evidência nesta execução |
|---|---|
| Captura de users, products e carts no banco | 10 + 20 + 7 linhas no banco `calango` |
| Paralelismo | Gantt da `etapa1_3_fixos`: 3 capturas simultâneas em `worker-1..3` |
| 3 workers fixos | `ps` separado do núcleo, Flower com 3 online, Graph em sucesso |
| Destruir os workers | `down`, filtro do projeto vazio, Flower com 3 Offline |
| Dinâmico com 5 | 5 réplicas `healthy`, Flower com 5 online, capturas em 3 réplicas diferentes |
| Reduzir para 2 sem derrubar serviços | Mesmos IDs e uptime antes e depois, 3 réplicas removidas |
| Ajuste sem perda | Réplica parada com task `running`; task em `success`, tentativa 1 |
| Escala automática 1 ↔ 5 | Log 1 → 5 → 4 → 3 → 2 → 1, Flower com 1, 5 e 1 online |
| Pico com ≥ 5 runs | 5 runs simultâneas, 20 tasks em `success`, tentativa 1 |
