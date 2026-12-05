# Atividade 02 · Airflow Distribuído · Calango Investimentos

**Aluno:** Christiano Henrique Carrilho Lopes da Silva · **Código de pessoa:** 1691353 · **Matrícula:** 262987

Execução completa em 05/12/2026, das 14:13 às 14:32 (America/Sao_Paulo), num ambiente limpo: volume do PostgreSQL recriado, sem runs anteriores. Todos os horários deste relatório estão em America/Sao_Paulo (UTC-3).

## Guia de leitura

| O que foi verificado | Resultado e onde conferir |
|---|---|
| Coleta e paralelismo | 10 usuários, 20 produtos e 7 carrinhos no PostgreSQL. As três capturas se sobrepuseram em workers distintos (seção 5). |
| Topologia e escala manual | Núcleo e workers sobem separadamente. Os três workers fixos são removidos. Na configuração dinâmica, a redução de cinco para dois preserva os serviços mantidos (seções 3–8). |
| Parada graciosa | A captura em andamento termina na primeira tentativa antes da saída da réplica (seção 9). |
| Política automática e pico | Cinco runs simultâneas, 20 tasks em sucesso na primeira tentativa e capacidade de 1 → 5 → 1 (seções 10–11). |
| DAG e agendamento | TaskFlow, XComs pequenos e horário de São Paulo configurados na DAG. Execuções agendadas confirmadas no Airflow (seções 1 e 12). |

**Ensaio complementar.** O caso da Calango relata que, na Black Friday, a demanda chegou a oito vezes o normal e dois workers fixos deixaram tasks mais de uma hora na fila. Por iniciativa própria, fiz um ensaio de duas horas para observar como a escala se comporta com picos repetidos, carga sustentada e retorno à ociosidade. A demonstração pedida no enunciado está na seção 11. A metodologia e os resultados adicionais estão no anexo [Ensaio complementar de duas horas](ensaio-duas-horas/relatorio-ensaio-duas-horas.pdf).

**Como as evidências foram produzidas.** Os prints de terminal são **capturas reais da janela do Terminal.app** do macOS: cada comando rodou de verdade numa janela do Terminal, com `TZ=America/Sao_Paulo` e o horário no cabeçalho de cada comando e no prompt, e a janela foi capturada com `screencapture -l <id da janela> -o` logo depois. Quando a saída não ocupa a janela toda, o espaço vazio abaixo do prompt foi recortado da imagem. O controlador de escala rodou numa janela própria do Terminal durante toda a etapa 8, e ela foi capturada durante e depois do pico. A saída de cada janela também foi gravada (via `tee`) em `evidencias-final/`, com o mesmo nome dos prints. Os prints do Airflow e do Flower foram capturados durante cada etapa, com o Google Chrome em modo headless (Playwright). O login no Airflow usou o admin local do `airflow-scheduler/.env`, e a senha não aparece em nenhum print, log ou arquivo. Nos comandos, `airflow_api` é um atalho local que chama a API REST do Airflow (`http://127.0.0.1:8080/api/v1`) com o mesmo admin do `.env`.

As saídas do primeiro ensaio, realizado em 29/11/2026, estão em `evidencias/`. Os registros do ensaio complementar do mesmo dia estão em `ensaio-duas-horas/`.

## 1. Arquitetura e versões

O laboratório usa dois projetos Docker Compose no mesmo host, com uma rede Docker compartilhada.

- **Núcleo**, projeto `calango-scheduler`: PostgreSQL 13 (metadados do Airflow e banco `calango`), Redis 7.2 (broker), `airflow-init`, scheduler, webserver e Flower. Cria a rede `calango-scheduler_airflow-net`. Webserver e Flower publicados só em `127.0.0.1`.
- **Workers**, projeto `calango-workers`: 3 workers fixos (`worker-1..3`) em `docker-compose-workers.yaml`, ou um serviço `airflow-worker` replicável em `docker-compose-workers-dynamic.yaml`. Usam a rede do núcleo como externa.
- **Controlador de escala** no host: `autoscaler/controlador.py`, Python padrão + Docker CLI.
- Imagem `apache/airflow:2.10.3` (provider Celery 3.8.3), `CeleryExecutor`, sem build próprio.

Configuração dos workers (bloco comum dos dois arquivos): `worker_concurrency=1`, `prefetch_multiplier=1`, `task_acks_late=True`, `DUMB_INIT_SETSID=0` (o `SIGTERM` chega só ao processo principal do Celery, que faz *warm shutdown*), `stop_grace_period: 3m`, `restart: unless-stopped`, `hostname_callable=socket.gethostname`.

DAG `captura_fakestore`: TaskFlow com três capturas independentes (`capturar_users`, `capturar_products`, `capturar_carts`) → `consolidar`. XCom via `return` com `{"recurso", "registros", "worker"}`. `start_date` com `pendulum` em `America/Sao_Paulo`, `catchup=False`, `schedule="@hourly"`, `max_active_runs=5`, `execution_timeout=2 min` e parâmetro `tempo_processamento_s`. Gravação no banco `calango` com `INSERT … ON CONFLICT (id) DO UPDATE`.

**`retries=0` é intencional.** A configuração desativa as novas tentativas da DAG para facilitar a verificação de falhas durante o ensaio. Todas as tasks documentadas terminaram em `success` na tentativa 1.

**Fonte da distribuição.** Quem executou cada task vem do Airflow: coluna `hostname` da task instance e XCom das capturas. Os contadores do Flower são só evidência visual de workers online e podem divergir. No print do pico, por exemplo, o worker `d6ddea79ed12`, removido na etapa 7, aparece `Offline` com `Active 1`, embora o Airflow registre a task dele concluída.

## 2. Preparo do ambiente

**Objetivo:** partir de um ambiente sem containers, volumes ou logs do Calango.

**Comandos:** `down` dos dois projetos de workers e `down -v` do núcleo. Antes, os serviços foram parados, o volume `calango-scheduler_calango-postgres-db` foi copiado para um arquivo `.tgz` e a pasta `airflow-scheduler/logs` foi movida para um backup fora do repositório.

![Preparo do ambiente](prints/00-preparo.png)

**Resultado:** volume removido, nenhum volume Calango restante e portas 8080/5555 livres às 14:13:41.

## 3. Etapa 1 · Carregamento do núcleo

**Objetivo:** subir PostgreSQL, Redis, inicialização, scheduler, webserver e Flower, separados dos workers.

**Comandos:** `docker compose -f airflow-scheduler/docker-compose-scheduler.yaml up -d` e `ps -a`.

![Subida do núcleo](prints/01-nucleo-up.png)

![ps -a do núcleo](prints/01-nucleo-ps.png)

**Resultado:** às 14:14:29, `calango-airflow-init` em `Exited (0)` e os outros cinco serviços `healthy`. Webserver em `127.0.0.1:8080` e Flower em `127.0.0.1:5555`.

## 4. Etapa 2 · Carregamento dos 3 workers fixos

**Objetivo:** subir os três workers Celery fixos em um projeto separado do núcleo.

**Comandos:** `docker compose -f airflow-workers/docker-compose-workers.yaml up -d` e `ps`. Depois, conferência da configuração no `worker-1` e `celery inspect ping`.

![Subida dos workers fixos](prints/02-workers-fixos-up.png)

![ps dos workers fixos](prints/02-workers-fixos-ps.png)

![Configuração do worker-1 e ping](prints/02-task-acks-late.png)

![Flower com 3 workers online](prints/02-flower-3-online.png)

**Resultado:** `calango-worker-1..3` `healthy` às 14:16:10, com hostnames `worker-1..3`. No `worker-1`, `task_acks_late` = `True` e `worker_concurrency` = `1`. `celery inspect ping`: 3 nós online. Flower às 14:16:25 com os 3 workers `Online`.

## 5. Etapa 3 · Run manual com 3 workers fixos

**Objetivo:** executar a DAG com as três capturas em paralelo, cada uma num worker, e gravar no banco.

**Comandos:** `airflow dags unpause captura_fakestore` e `airflow dags trigger captura_fakestore -r etapa1_3_fixos -c '{"tempo_processamento_s": 20}'`, no container do webserver.

![Despausa e disparo](prints/03-disparo.png)

**Run agendada criada ao despausar.** Às 14:16:58, ao despausar a DAG, o scheduler criou a run `scheduled__2026-12-05T16:00:00+00:00` (intervalo 13:00–14:00 de São Paulo), o comportamento de `catchup=False` para o intervalo mais recente. Ela rodou com o padrão `tempo_processamento_s=0` entre 14:16:59 e 14:17:25, em `success`, junto com a run manual. As capturas dela ocuparam os 3 workers até 14:17:02, e por isso as capturas da run manual começaram às 14:17:02 e 14:17:03.

![Graph da run etapa1_3_fixos](prints/03-airflow-graph.png)

![Gantt com as 3 capturas sobrepostas](prints/03-airflow-gantt.png)

![XCom do consolidar](prints/03-airflow-xcom-consolidar.png)

![Grid da DAG](prints/03-airflow-grid.png)

![Contagem nas tabelas e task instances](prints/03-banco-e-tasks.png)

| Task (run `etapa1_3_fixos`) | Worker | Início | Fim | Tentativa |
|---|---|---|---|---|
| capturar_carts | worker-3 | 14:17:02 | 14:17:24 | 1 |
| capturar_products | worker-1 | 14:17:02 | 14:17:30 | 1 |
| capturar_users | worker-2 | 14:17:03 | 14:17:25 | 1 |
| consolidar | worker-3 | 14:17:31 | 14:17:31 | 1 |

**Resultado:** run em `success` (14:17:00–14:17:31). As três capturas rodaram ao mesmo tempo entre 14:17:03 e 14:17:24, cada uma em um worker diferente. XCom de `consolidar`: `distribuicao = {carts: worker-3, products: worker-1, users: worker-2}` e `total_registros = 37`. Banco `calango`: `users` 10, `products` 20, `carts` 7 linhas. Somando as tabelas, são 37 linhas, sem duplicatas entre as duas runs. A coluna `run_id` guarda a última run que gravou cada linha (aqui, as 37 são da `etapa1_3_fixos`).

## 6. Etapa 4 · Parar e destruir os workers fixos

**Objetivo:** remover os 3 workers mantendo o núcleo de pé.

**Comandos:** `docker compose -f airflow-workers/docker-compose-workers.yaml down`, `docker ps -a --filter label=com.docker.compose.project=calango-workers` e `ps` do núcleo.

![Destruição dos workers](prints/04-destruir-workers.png)

![Flower com os 3 workers Offline](prints/04-flower-3-offline.png)

**Resultado:** às 14:18:20, os 3 containers estavam removidos, o filtro do projeto `calango-workers` voltou vazio e o núcleo seguia `healthy`. `celery inspect ping` não teve resposta. Flower às 14:18:28 com `worker-1..3` `Offline`.

## 7. Etapa 5 · Workers dinâmicos subindo com 5

**Objetivo:** subir o serviço replicável com 5 réplicas e mostrar a distribuição entre elas.

**Comandos:** `docker compose -f airflow-workers/docker-compose-workers-dynamic.yaml up -d --scale airflow-worker=5`, `ps`, hostnames via `docker inspect` e `ping`. Depois, `airflow dags trigger captura_fakestore -r etapa3_dinamico_5 -c '{"tempo_processamento_s": 20}'`.

![Subida dinâmica com 5](prints/05-dinamico-up.png)

![ps, hostnames e ping das 5 réplicas](prints/05-dinamico-ps.png)

![Flower com 5 online](prints/05-flower-5-online.png)

![Disparo da run etapa3_dinamico_5](prints/05-disparo.png)

![Graph da run etapa3_dinamico_5](prints/05-airflow-graph.png)

![Distribuição por hostname](prints/05-distribuicao.png)

**Resultado:** 5 réplicas `healthy` às 14:18:52. O hostname de cada réplica é o ID curto do container: `54588b88afda`, `d6ddea79ed12`, `9b9c1c0ec017`, `5494dba689c1` e `d337c7f8203e`. Ping: 5 nós online; Flower com 5 `Online` às 14:19:00. Run `etapa3_dinamico_5` em `success` (14:19:05–14:19:28): `capturar_carts` em `d337c7f8203e`, `capturar_users` em `54588b88afda`, `capturar_products` em `9b9c1c0ec017` e `consolidar` em `9b9c1c0ec017`, todas na tentativa 1.

## 8. Etapa 6 · Reduzir de 5 para 2 sem derrubar serviços

**Objetivo:** reduzir para 2 réplicas com a DAG ociosa e o controlador desligado, sem recriar o núcleo nem as réplicas mantidas.

**Comandos:** `docker ps --format '{{.ID}} {{.Names}} {{.Status}}'` antes e depois de `docker compose -f airflow-workers/docker-compose-workers-dynamic.yaml up -d --no-recreate --scale airflow-worker=2`.

![Redução para 2 com os mesmos IDs](prints/06-reduzir-para-2.png)

![Flower com 2 online](prints/06-flower-2-online.png)

**Resultado:** às 14:19:43 e às 14:19:46, os mesmos IDs no núcleo (`0fb5d0ba1ee0`, `db9d629b2c03`, `4c1d4b928e15`, `4329e355edde`, `18b321c109ea`, todos `Up 5 minutes`) e nas réplicas 1 e 2 (`54588b88afda`, `d6ddea79ed12`, `Up About a minute`). O Compose removeu as réplicas 3, 4 e 5. Ping: 2 nós online. Flower com 2 `Online`.

## 9. Etapa 7 · Remoção de uma réplica com task em execução

**Objetivo:** provar que a parada usada pelo controlador não perde a task que a réplica está executando.

**Comandos:** com 2 réplicas, `airflow dags trigger captura_fakestore -r etapa5_remocao_task_ativa -c '{"tempo_processamento_s": 20}'`. Depois, a consulta batch da API (a mesma do controlador) e `python3 autoscaler/controlador.py --remover d6ddea79ed12`.

![Disparo da run etapa5_remocao_task_ativa](prints/07-disparo.png)

![Consulta batch com a task running](prints/07-consulta-batch.png)

![Remoção da réplica ocupada](prints/07-remover.png)

![Resultado das tasks](prints/07-tasks-resultado.png)

![Graph da run etapa5_remocao_task_ativa](prints/07-airflow-graph.png)

![Log da task que rodava na réplica removida](prints/07-airflow-log-capturar-users.png)

| Evento | Horário |
|---|---|
| Início de `capturar_users` em `d6ddea79ed12` e de `capturar_products` em `54588b88afda` | 14:20:12 |
| Consulta batch: `capturar_users` `running` em `d6ddea79ed12`, `capturar_carts` `queued` | 14:20:16 |
| Parada solicitada (`docker stop --timeout 180`) com a task `running` | 14:20:21 |
| `capturar_users` concluída em `success`, tentativa 1 | 14:20:32 |
| Container `d6ddea79ed12` saiu com código 0 (13,2 s após o pedido) e foi removido | 14:20:35 |
| `capturar_carts`, que estava na fila, executada em `54588b88afda` | 14:20:32–14:20:53 |
| Run em `success` | 14:20:55 |

**Resultado:** o *warm shutdown* do Celery esperou a captura terminar antes de o container sair. O log da task mostra o worker `d6ddea79ed12` gravando 10 registros e retornando às 14:20:32. Nenhuma task falhou ou foi repetida: as 4 tasks terminaram na tentativa 1.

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

**Referências da abordagem.** A fórmula foi adaptada da [documentação do chart do Airflow com KEDA](https://airflow.apache.org/docs/helm-chart/stable/keda.html). O controlador usa o [endpoint de listagem em lote do Airflow 2.10.3](https://github.com/apache/airflow/blob/2.10.3/airflow/api_connexion/endpoints/task_instance_endpoint.py) para obter os estados e hostnames.

## 11. Etapa 8 · Pico (Black Friday) com escala automática

**Objetivo:** com 1 réplica e o controlador ligado, criar 5 runs simultâneas de 20 s por captura e observar a capacidade subir no pico e descer depois, sem tasks com falha.

**Comandos:** `docker compose -f airflow-workers/docker-compose-workers-dynamic.yaml up -d --no-recreate --scale airflow-worker=1`, `python3 autoscaler/controlador.py` numa janela do Terminal e `python3 scripts/disparar_pico.py --runs 5 --tempo 20` em outra, às 14:21:55, longe da virada da hora.

### Antes do pico

![Uma réplica antes do pico](prints/08-inicio-1-replica.png)

![Flower com 1 online antes do pico](prints/08-flower-1-online-inicio.png)

![Disparo das 5 runs](prints/08-disparo-pico.png)

### Durante o pico

![Janela do controlador: subiu 1 → 5](prints/08-controlador-pico.png)

![ps com 5 réplicas e fila durante o pico](prints/08-pico-ps-5.png)

![Flower com 5 online no pico](prints/08-flower-5-online-pico.png)

![Grid com as 5 runs em execução](prints/08-airflow-grid-pico.png)

### Depois do pico

![Janela do controlador: descida 5 → 1](prints/08-controlador-fim.png)

![Grid com as 5 runs em sucesso](prints/08-airflow-grid-fim.png)

![Graph de uma run do pico](prints/08-airflow-graph-pico-01.png)

![Gantt de uma run do pico](prints/08-airflow-gantt-pico-02.png)

![Flower com 1 online depois do pico](prints/08-flower-1-online-fim.png)

![ps com 1 réplica depois do pico](prints/08-pico-ps-fim.png)

![Log do controlador: 1 → 5 → 1](prints/08-controlador-log.png)

![Distribuição por hostname no pico](prints/08-pico-distribuicao-1.png)

![Estado de todas as runs da sessão](prints/08-pico-distribuicao-2.png)

**Linha do tempo (log do controlador)**

| Horário | Evento |
|---|---|
| 14:21:42 | Controlador iniciado com 1 réplica (`54588b88afda`) |
| 14:21:56 | 5 runs criadas: `pico__20261205T172155931749__01` a `__05` |
| 14:21:58 | `queued=14 running=1 total=15 meta=5 atual=1` → **subiu 1 → 5** (`dd5830b6d1e8`, `d276b233dde7`, `dd4c30f8650f`, `efd6531ee3c9`) |
| 14:22:06 | As 4 réplicas novas começam a executar capturas |
| 14:22:08 | `queued=10 running=5`: 5 workers ocupados e fila ainda com 10 tasks |
| 14:22:15 | `ps` com 5 réplicas `healthy` e 15 tasks na fila ou em execução; Flower com 5 online (14:22:21); Grid com 5 runs em execução (14:22:26) |
| 14:23:00 | Primeiro ciclo com capacidade excedente (`meta=4 atual=5`) |
| 14:23:01–14:23:10 | As 5 runs terminam em `success` |
| 14:23:33 | **desceu 5 → 4** (`efd6531ee3c9`, código 0 após 2,1 s) |
| 14:24:12 | **desceu 4 → 3** (`dd4c30f8650f`, código 0 após 2,6 s) |
| 14:24:50 | **desceu 3 → 2** (`d276b233dde7`, código 0 após 2,1 s) |
| 14:25:28 | **desceu 2 → 1** (`dd5830b6d1e8`, código 0 após 2,0 s) |
| 14:25:59 | Flower com 1 online; `ps` com 1 réplica (`54588b88afda`) e 1 nó no ping às 14:26:02 |
| 14:32:27 | Controlador interrompido pelo operador (Ctrl-C) |

Entre 14:25:28 e 14:32:27 o controlador ficou ligado, só mantendo 1 réplica (`meta=1 atual=1 | manter`). A interrupção atrasou alguns minutos em relação ao fim do pico, sem efeito nos resultados.

**Distribuição das 20 tasks do pico** (fonte: Airflow; todas em `success`, tentativa 1)

| Worker | Origem | Capturas | Consolidações |
|---|---|---|---|
| 54588b88afda | réplica inicial | 3 | 3 |
| d276b233dde7 | criada no pico | 3 | 1 |
| dd4c30f8650f | criada no pico | 3 | 0 |
| dd5830b6d1e8 | criada no pico | 3 | 0 |
| efd6531ee3c9 | criada no pico | 3 | 1 |

**Resultado.** O disparo das cinco runs terminou às 14:21:56. O controlador registrou a expansão de uma para cinco réplicas às 14:21:58. As quatro novas réplicas começaram a executar capturas às 14:22:06 e fizeram 12 das 15 capturas do pico. Todas as capturas terminaram em cerca de 1 min 13 s. Com um único worker e um slot, só os 15 intervalos de 20 s somariam pelo menos 5 min, um limite teórico para o mesmo lote. A capacidade voltou a uma réplica entre 14:23:33 e 14:25:28, com código 0 em cada parada. O Graph mostra as tasks de uma run representativa. O Grid e a consulta aos metadados confirmam que as cinco runs e suas 20 tasks terminaram em sucesso, na primeira tentativa.

## 12. Runs agendadas durante a sessão

| Run | Origem | Intervalo | Execução | Estado |
|---|---|---|---|---|
| `scheduled__2026-12-05T16:00:00+00:00` | criada ao despausar a DAG (`catchup=False`) | 13:00–14:00 | 14:16:59–14:17:25 | success |
| `scheduled__2026-12-05T17:00:00+00:00` | agendamento `@hourly` | 14:00–15:00 | 15:00:00–15:00:05 | success |

A run das 15:00 rodou depois do fim das etapas, com o controlador já desligado e o ambiente em 1 réplica. As 4 tasks rodaram em `54588b88afda` (`tempo_processamento_s=0`), em `success` na tentativa 1. Nenhuma run `@hourly` caiu durante as etapas.

![Runs agendadas da sessão](prints/09-run-horaria-15h.png)
