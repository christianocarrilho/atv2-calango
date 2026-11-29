# Plano de implementação — Atividade 02 · Airflow Distribuído (Calango Investimentos)

**Autor:** Christiano Henrique Carrilho Lopes da Silva
**Código de pessoa:** 1691353
**Matrícula:** 262987

Este plano organiza a implementação e a coleta de evidências da Atividade 02. Ele segue o [enunciado](../Atividade%2002%20-%20Airflow%20Distribuído.pdf) e usa o [laboratório da Aula 4](../../../../Aula%204/Laboratório%20Encontro%2004%20-%20Airflow%20Distribuído.pdf) (`airlflow_distribuído_aula/`) como referência de organização, de imagens e de comandos. A escala automática é o único ponto sem roteiro na aula. Para ela, o plano usa mecanismos documentados do Docker Compose, do Celery e do Airflow, sem atalhos.

Esta versão incorpora a revisão cruzada com o Codex. As decisões fechadas foram: controlador no host, redução graciosa com prazo limitado e ambiente Calango isolado do laboratório.

---

## 1. Rastreabilidade do enunciado

Cada linha do enunciado corresponde a uma etapa deste plano. Nenhuma etapa fora dessa lista entra no escopo.

| # | Exigência do enunciado | Seção do plano | Evidência no relatório |
|---|---|---|---|
| E1 | Capturar `users`, `products` e `carts` da FakeStore API via request ao endpoint | §4 | Graph + consulta ao banco |
| E2 | Armazenar os dados no banco de dados (“outra estrutura”, sem a esteira medalhão do MVP) | §3, §4 | Consulta às três tabelas |
| E3 | Paralelizar a captura dos três recursos | §4 | Graph/Gantt com as três tasks simultâneas |
| E4 | Estrutura distribuída com `CeleryExecutor` e **3 workers fixos** | §5.1 | Carregamentos separados, Flower com 3 workers, Graph |
| E5 | Parar e destruir os containers dos workers | §5.2 | Saída do `down` e `docker ps` |
| E6 | Modificar para criar workers **de forma dinâmica** | §5.3 | Arquivo dinâmico + `ps` |
| E7 | Subir com **5 workers** | §5.3 | `ps` + Flower com 5 online |
| E8 | **Sem derrubar os serviços**, reduzir para **2 workers** | §5.4 | `ps` mostrando serviços centrais e 2 workers intactos |
| E9 | Escala automática **1–5 workers**, sem intervenção manual | §6 | Log do controlador + `ps` + Flower |
| E10 | Ajuste **sem perda de trabalho** | §6.4 | Graph sem falhas e tentativa 1 em todas as tasks |
| E11 | Simular o pico: **≥ 5 execuções simultâneas**, ~20 s por task de captura | §7 | Grid com 5 runs + log do controlador |
| E12 | Descrever a abordagem: sinal usado, quando aumenta, quando diminui e alternativas | §6.5 | Seção do relatório |
| R1 | TaskFlow (`@dag`/`@task`), dependências pelas chamadas | §4 | Código da DAG |
| R2 | XCom automático via `return`, só dados pequenos | §4 | Aba XCom |
| R3 | `pendulum` com `America/Sao_Paulo`, `start_date` e `catchup=False` | §4 | Código da DAG |
| ENT | Relatório por etapa em PDF, com prints das UIs e saídas de terminal | §8 | PDF |

---

## 2. Estrutura do repositório `atv2-calango`

A estrutura repete a separação do laboratório entre a **Máquina 1** (núcleo) e a **Máquina 2** (workers). O controlador de escala é um processo no host. Ele usa o Docker CLI local e os mesmos arquivos Compose, sem montar o socket do Docker em um container.

```
atv2-calango/
├── airflow-scheduler/                     # Máquina 1 — núcleo
│   ├── docker-compose-scheduler.yaml      # name: calango-scheduler
│   ├── .env.example                       # chaves e credenciais (a cópia .env não é versionada)
│   ├── dags/
│   │   └── calango_captura_fakestore.py   # DAG única usada em todas as etapas
│   ├── plugins/
│   ├── logs/                              # ignorada no git
│   └── initdb/
│       └── banco-calango.sql              # inicialização idempotente do banco de dados
├── airflow-workers/                       # Máquina 2 — força de trabalho
│   ├── docker-compose-workers.yaml        # name: calango-workers · 3 workers fixos
│   ├── docker-compose-workers-dynamic.yaml# name: calango-workers · 1 serviço replicável
│   └── .env.example
├── autoscaler/                            # controlador de capacidade (roda no host)
│   ├── politica.py                        # decisão pura: demanda → nº de workers
│   ├── controlador.py                     # laço: mede, decide, aplica e registra em log
│   ├── config.env.example                 # limites, intervalos e credencial da API
│   └── tests/test_politica.py
├── scripts/
│   └── disparar_pico.sh                   # cria ≥ 5 DAG runs simultâneas via API REST
└── docs/
    ├── implementacao/                     # planos
    └── relatorio/                         # relatório por etapa + prints → PDF
```

- **Versões:** iguais às do laboratório: `apache/airflow:2.10.3`, `postgres:13`, `redis:7.2`. A imagem oficial do Airflow já traz `requests` e o provider PostgreSQL, então workers e scheduler usam a imagem sem build próprio.
- **Isolamento da Aula 4:** os projetos Compose se chamam `calango-scheduler` e `calango-workers`. Os `container_name` usam o prefixo `calango-` (`calango-postgres`, `calango-redis`, `calango-webserver`…). Assim, a atividade não reaproveita volumes nem rede do laboratório e não disputa nomes de container com ele. A rede compartilhada passa a ser `calango-scheduler_airflow-net`. As portas continuam as do laboratório, então o ambiente da aula precisa estar parado.
- **Controlador:** usa apenas a biblioteca padrão do Python (`urllib`, `json`, `subprocess`, `logging`), então não exige instalação de dependências no host.
- **Cabeçalhos:** todos os arquivos escritos à mão recebem o cabeçalho com autor e responsabilidade.

---

## 3. Armazenamento dos dados coletados

- **Onde:** um banco `calango` separado do banco de metadados `airflow`, no mesmo serviço PostgreSQL da Máquina 1. Os metadados do Airflow ficam isolados dos dados de negócio, sem adicionar outro serviço ao ambiente.
- **Inicialização idempotente:** um serviço de execução única, `calango-db-init` (imagem `postgres:13`, que já tem o `psql`), roda `initdb/banco-calango.sql` depois que o PostgreSQL fica *healthy*. O scheduler e os workers só sobem quando ele termina com sucesso. O script pode rodar a cada subida:
  - **Banco:** o PostgreSQL não aceita `CREATE DATABASE IF NOT EXISTS`. Por isso o script consulta `pg_database` e só executa o `CREATE DATABASE` se o banco não existir, com a construção `SELECT 'CREATE DATABASE calango' WHERE NOT EXISTS (...) \gexec` do `psql` ([PostgreSQL 13 — CREATE DATABASE](https://www.postgresql.org/docs/13/sql-createdatabase.html)).
  - **Tabelas:** `\connect calango` seguido de `CREATE TABLE IF NOT EXISTS`.

  Diferente do `/docker-entrypoint-initdb.d/`, que só roda com o volume vazio, essa inicialização funciona com qualquer volume. Os dados e o histórico do Airflow, que servem de evidência, são preservados entre reinícios. O `down -v` fica só como limpeza opcional no encerramento (§8).
- **Tabelas:** `users`, `products` e `carts`. Cada uma tem `id` (PK, o identificador da API), `dados JSONB` com o registro recebido, `run_id` e `coletado_em TIMESTAMPTZ`. O registro é guardado como a API o devolve, sem normalização que o enunciado não pede.
- **Escrita idempotente:** `INSERT … ON CONFLICT (id) DO UPDATE`. Execuções simultâneas e reexecuções atualizam o mesmo registro e não duplicam linhas.
- **Acesso:** `PostgresHook` com a Connection `calango_postgres`, provisionada por variável de ambiente `AIRFLOW_CONN_CALANGO_POSTGRES` no `.env` da Máquina 1 e no da Máquina 2. As tasks rodam nos workers, então ambos precisam dela.

---

## 4. DAG `calango_captura_fakestore`

```
                 ┌─ capturar_users ────┐
(chamadas)  ─────┼─ capturar_products ─┼──▶ consolidar_captura
                 └─ capturar_carts ────┘
```

- **TaskFlow:** `@dag` e `@task`. As três capturas são chamadas independentes (paralelismo, E3). `consolidar_captura(users, products, carts)` recebe os três retornos, e a dependência sai da própria chamada (R1). Não há `>>`.
- **Captura:** uma função interna `_capturar(recurso)` faz `requests.get("https://fakestoreapi.com/{recurso}", timeout=…)`, valida o status HTTP e grava no banco (§3). Cada `@task` chama essa função com o seu recurso.
- **Tempo de processamento simulado (E11):** parâmetro da DAG `tempo_processamento_s` (Airflow `Param`), aplicado com `time.sleep` em cada task de captura. O padrão é **0**, para que as execuções `@hourly` não esperem sem motivo. O script de pico passa **20** no `conf` de cada run (§7).
- **XCom (R2):** cada captura retorna só `{"recurso": ..., "registros": n, "worker": hostname}`. Os registros completos vão para o banco e nunca passam pelo XCom. O `hostname` mostra em qual worker cada task rodou, como no laboratório.
- **Agendamento (R3):** `start_date=pendulum.datetime(..., tz="America/Sao_Paulo")` e `catchup=False`. `AIRFLOW__CORE__DEFAULT_TIMEZONE` e o fuso da UI ficam em `America/Sao_Paulo`, como no laboratório. `schedule="@hourly"`, com a justificativa em §9.
- **Duração máxima por task:** `execution_timeout` em `default_args` vale para **todas** as tasks da DAG, inclusive `consolidar_captura`. Proposta: 2 minutos, folgado para 20 s de simulação mais a requisição HTTP. Uma task que passar do próprio limite falha por timeout, e isso é falha da task, não perda causada pela escala. O limite também define quanto tempo um worker leva para sair (§6.4).
- **Sem `retries`:** o enunciado não pede retentativas. Sem elas, a tentativa 1 com sucesso em todas as tasks prova que o ajuste de capacidade não perdeu trabalho (E10). Uma retentativa poderia esconder uma task interrompida.
- **Execuções simultâneas:** `max_active_runs` ≥ 5 na DAG. Os padrões `parallelism=32` e `max_active_tasks_per_dag=16` já comportam 5 runs × 4 tasks.

---

## 5. Etapas com workers fixos e dinâmicos

Todos os comandos seguem o laboratório: o `-f` é explícito e o núcleo sobe antes dos workers, porque cria a rede `calango-scheduler_airflow-net`.

### 5.1 Núcleo + 3 workers fixos (E4)

1. `airflow-scheduler/`: `docker compose -f docker-compose-scheduler.yaml up -d` e `ps -a`. Print do carregamento da Máquina 1, com `calango-db-init` e `airflow-init` em `Exited (0)`.
2. `airflow-workers/docker-compose-workers.yaml`: três serviços `airflow-worker-1..3` herdando `x-worker-common`, com `hostname: worker-N` e alias de rede, como nos Passos 4 e 7 do laboratório. `AIRFLOW__CELERY__WORKER_CONCURRENCY: 2`, como no Passo 6.
3. `docker compose -f docker-compose-workers.yaml up -d` e `ps`. Print do carregamento da Máquina 2, separado do primeiro.
4. Ativar e disparar a DAG. Prints do Flower (3 workers **Online**), do Graph com as quatro tasks em sucesso, dos logs com o worker de cada captura e de `SELECT count(*)` nas três tabelas.

### 5.2 Parar e destruir os workers (E5)

`docker compose -f docker-compose-workers.yaml down`, seguido de `docker ps --filter label=com.docker.compose.project=calango-workers`, que deve sair vazio. Print mostrando que o núcleo continua de pé (`ps` da Máquina 1) e Flower com os 3 workers **Offline**.

### 5.3 Workers dinâmicos, subindo com 5 (E6, E7)

1. `docker-compose-workers-dynamic.yaml`: um serviço `airflow-worker` sem `container_name` e sem `hostname`, como no laboratório. Assim, o hostname de cada réplica é o ID curto do container, que o controlador usa em §6.3. Recebe três acréscimos, todos usados também pela escala automática (§6.4):
   - `AIRFLOW__CELERY__WORKER_CONCURRENCY: 2`
   - `DUMB_INIT_SETSID: "0"`
   - `stop_grace_period` maior que o `execution_timeout`, com margem (proposta: `3m` para o limite de 2 min)
2. `docker compose -f docker-compose-workers-dynamic.yaml up -d --scale airflow-worker=5` e `ps`. Print do Flower com 5 workers online e de uma execução da DAG.

### 5.4 Reduzir para 2 sem derrubar os serviços (E8)

1. Registrar `docker ps --format '{{.ID}} {{.Names}} {{.Status}}'` antes.
2. `docker compose -f docker-compose-workers-dynamic.yaml up -d --no-recreate --scale airflow-worker=2`.
3. Registrar o mesmo `docker ps` depois. Os IDs e o *uptime* do núcleo e dos 2 workers restantes devem ser os mesmos, e só 3 containers são removidos. Print do Flower com 2 online.

Com os acréscimos de §5.3, a redução é segura mesmo com tasks em execução. O laboratório (Passo 9) avisa que remover um worker no meio de uma task a faz falhar, e §6.4 explica por que a configuração acima evita isso.

---

## 6. Escala automática (E9, E10, E12)

### 6.1 Por que o Compose sozinho não basta

O `docker compose --scale` muda a quantidade de réplicas, mas só quando alguém executa o comando. O próprio laboratório diz que, em produção, “essa decisão costuma ficar com um serviço de autoscaling, que acompanha o tamanho da fila”. A solução tem três partes:

| Parte | Ferramenta | Responsabilidade |
|---|---|---|
| Medir a demanda | API REST estável do Airflow | Fonte oficial do estado das tasks e do worker que executa cada uma |
| Decidir a capacidade | `politica.py` (função pura, testada) | Demanda → número de workers entre 1 e 5 |
| Aplicar | Docker CLI e Docker Compose no host | Criar réplicas e desligar réplicas ociosas com segurança |

O controlador é um processo Python no host, iniciado com `python3 autoscaler/controlador.py`. Ele roda em laço com intervalo fixo (ex.: 10 s), não depende da DAG e grava o log em arquivo e no terminal.

### 6.2 Sinal usado na decisão

**Demanda = tasks `queued` + tasks `running`** na fila `default`, consultadas a cada ciclo com `POST /api/v1/dags/~/dagRuns/~/taskInstances/list` (`state: ["queued","running"]`, `queue: ["default"]`). A resposta traz a contagem e, para as tasks em execução, o `hostname` do worker.

- `queued`: já enviada ao broker e esperando vaga. É a fila que atrasou os relatórios na Black Friday.
- `running`: ocupa uma vaga agora. Se o controlador contasse só a fila, ela pareceria vazia enquanto os workers ainda processam, e ele reduziria a capacidade cedo demais.

**Capacidade alvo** = `clamp(ceil(demanda / WORKER_CONCURRENCY), 1, 5)`.

O chart Helm oficial do Airflow usa essa mesma fórmula na integração com KEDA ([Airflow Helm Chart — KEDA](https://airflow.apache.org/docs/helm-chart/stable/keda.html)), ou seja, o critério segue a prática documentada do projeto. A diferença está na fonte: o chart consulta o banco de metadados direto, e este plano consulta a API pública. A API não acopla o controlador ao esquema interno do Airflow e permite um usuário só de leitura.

### 6.3 Quando aumenta e quando diminui

| Situação | Ação |
|---|---|
| `alvo > atual` | **Aumenta na hora:** `docker compose -f airflow-workers/docker-compose-workers-dynamic.yaml up -d --no-recreate --scale airflow-worker=<alvo>`. Os workers existentes não são reiniciados. |
| `alvo < atual` em **6 ciclos seguidos** (janela de estabilização de 60 s) | **Diminui** para o **maior alvo observado na janela**, com o procedimento abaixo. A janela evita ligar e desligar workers entre ondas de tasks. Qualquer ciclo com `alvo >= atual` zera a contagem. |
| `alvo == atual` ou API indisponível | Não faz nada e registra o motivo. Na dúvida, não remove capacidade. |
| Redução em andamento (container ainda saindo) | Continua medindo e registrando, mas só aplica uma nova ação quando a saída termina. Uma ação por vez evita que o Compose conte um container em desligamento como capacidade. |

**Contagem de `atual`:** são as réplicas existentes, inclusive as que ainda estão subindo (cerca de 30 s até ficarem online). Assim, o controlador não cria réplicas de novo, a cada ciclo, enquanto as anteriores inicializam.

**Procedimento de redução:**

1. Listar as réplicas com `docker ps --filter label=com.docker.compose.project=calango-workers --filter label=com.docker.compose.service=airflow-worker`.
2. Escolher primeiro as réplicas **ociosas**: aquelas cujo ID curto (o hostname do worker) não aparece como `hostname` de nenhuma task `running` na resposta da API.
3. `docker stop <container>`. O Docker usa o `stop_grace_period` do Compose como prazo e envia `SIGTERM`, o que dispara o desligamento gracioso (§6.4).
4. Esperar o container sair (`docker wait`) e só então removê-lo com `docker rm`. Registrar no log o horário da saída.

A escolha pela ociosidade evita esperas, mas não garante nada sozinha: uma task pode chegar entre a consulta e o `stop`. A garantia continua sendo o desligamento gracioso.

Os limites `MIN_WORKERS=1` e `MAX_WORKERS=5` ficam em `autoscaler/config.env`, e a função pura os aplica sempre. Cada ciclo grava uma linha de log estruturada: horário, `queued`, `running`, alvo, réplicas atuais, ação e containers afetados. Esse log é a evidência principal de E9.

### 6.4 Redução sem perda de trabalho (E10)

A garantia vem do desligamento gracioso (*warm shutdown*) do Celery, com prazo limitado e configurado em quatro pontos:

1. **`DUMB_INIT_SETSID: "0"`** no worker. Por padrão, o `dumb-init` da imagem do Airflow repassa o `SIGTERM` para todo o grupo de processos, inclusive para a task em execução. Por isso as tasks falharam no Passo 8 do laboratório. Com `0`, só o processo principal do Celery recebe o sinal: ele para de consumir a fila e espera as tasks em andamento terminarem. Esta é a configuração que a documentação da imagem indica para workers Celery ([Entrypoint da imagem Airflow — sinais](https://airflow.apache.org/docs/docker-stack/entrypoint.html), [Celery — Stopping the worker](https://docs.celeryq.dev/en/stable/userguide/workers.html#stopping-the-worker)).
2. **`execution_timeout` em todas as tasks (§4).** Limita quanto tempo uma task pode ocupar um worker.
3. **`stop_grace_period` maior que o `execution_timeout`, com margem.** Nenhuma task dentro do próprio limite pode receber `SIGKILL` durante a redução, e o controlador nunca espera indefinidamente por uma task travada ([Compose — stop_grace_period](https://docs.docker.com/reference/compose-file/services/#stop_grace_period)).
4. **`task_acks_late` (padrão do Airflow) e `worker_prefetch_multiplier=1`.** Uma mensagem reservada mas ainda não iniciada volta para a fila quando o worker sai e é pega por outro worker.

**Validação específica:** disparar a DAG e forçar a redução enquanto uma captura está ativa no worker escolhido. Conferir três pontos: (a) o log da captura termina em sucesso na tentativa 1; (b) o `docker wait` retorna depois do horário de fim da task; (c) o Graph não tem tasks com falha. Os prints e o log entram no relatório.

### 6.5 Alternativas consideradas (para o relatório)

| Alternativa | Por que não foi a escolhida |
|---|---|
| Escala manual com `--scale` (Passo 9 do laboratório) | Exige intervenção humana, o que o enunciado proíbe. |
| `celery worker --autoscale=max,min` | Ajusta **processos dentro de um worker**, não a quantidade de workers. O container continua ligado e o custo ocioso continua. |
| Métrica de CPU / Kubernetes HPA | Tasks de I/O e espera (requisição HTTP, `sleep`) usam pouca CPU. A fila pode crescer sem a CPU subir. |
| Só o tamanho da lista `default` no Redis | Ignora as tasks em execução, então reduz durante o processamento. Além disso, acopla o controlador ao formato interno do Kombu. |
| Reduzir com `--scale` menor | O Compose remove as réplicas de número mais alto, ocupadas ou não. Escolher as ociosas reduz a espera. |
| `docker stop --timeout -1` (espera sem limite) | Uma task travada bloquearia o controlador para sempre, e ele deixaria de reagir a novos picos. O prazo derivado do `execution_timeout` dá a mesma proteção com limite conhecido. |
| Controlador em container com o socket do Docker | Montar o socket dá ao container acesso equivalente a root no host e exige montar o projeto no mesmo caminho absoluto. No host, o controlador usa o Docker CLI local sem essas montagens. |
| KEDA + Kubernetes (chart oficial) | É a solução de referência para produção e usa a mesma fórmula, mas troca a plataforma Docker Compose usada na disciplina. Fica registrada como evolução natural. |
| Docker Swarm (`docker service scale`) | Swarm também não tem autoscaling nativo e ainda precisaria de um controlador. Mudaria a plataforma sem ganho. |

### 6.6 Detalhes de implementação do controlador

- **Execução:** processo no host, só com a biblioteca padrão do Python 3. Chama `docker` e `docker compose` via `subprocess`, com os caminhos dos arquivos Compose a partir da raiz do repositório.
- **Usuário da API:** o `airflow-init` cria um usuário `autoscaler` com papel **Viewer**. O núcleo habilita `AIRFLOW__API__AUTH_BACKENDS=airflow.api.auth.backend.basic_auth,airflow.api.auth.backend.session`. O controlador acessa `http://localhost:8080` com essa credencial, lida de `autoscaler/config.env`.
- **Testes unitários de `politica.py`:**
  - demanda zero → 1 worker;
  - demanda 1–2 → 1;
  - demanda 15 → 5 (teto);
  - redução só depois da janela de estabilização;
  - API indisponível → mantém a capacidade;
  - escolha das réplicas ociosas antes das ocupadas.

---

## 7. Simulação do pico (E11)

1. **Estado inicial:** núcleo de pé, `docker-compose-workers-dynamic.yaml` com **1** worker e controlador ligado no host (`python3 autoscaler/controlador.py`). Print do Flower com 1 worker.
2. **Disparo:** `scripts/disparar_pico.sh` cria **5 DAG runs ao mesmo tempo** com `POST /api/v1/dags/calango_captura_fakestore/dagRuns` em paralelo. Cada run recebe `dag_run_id` e `logical_date` distintos (no Airflow 2.10 a data lógica é única por DAG) e `conf: {"tempo_processamento_s": 20}`. O número de runs é parâmetro do script, com padrão 5.
   Para manter a conta abaixo exata, o disparo é feito longe da virada da hora. Se uma execução agendada (`@hourly`) coincidir com o teste, ela soma demanda legítima ao pico e fica registrada no log do controlador e no relatório.
3. **Conta esperada:** 5 runs × 3 capturas = 15 tasks de 20 s. Com concorrência 2, a demanda máxima pede `ceil(15/2)=8` workers, limitado a **5**. O teste precisa mostrar a subida de 1 até 5.
4. **Coleta durante e depois do pico:**
   - log do controlador (subida e descida com horários e containers afetados);
   - `docker compose -f docker-compose-workers-dynamic.yaml ps` em momentos marcados (1 → 5 → 1);
   - Flower → Workers (5 online no pico e 1 online depois);
   - Redis Commander com a fila `default` cheia no início;
   - Grid/Graph das 5 runs, todas em sucesso e sem falhas.
5. **Prova de que a capacidade nova processou o pico:** para cada réplica criada durante o pico, cruzar três registros:
   - o horário em que ela ficou **Online** no Flower;
   - o `hostname` de pelo menos uma captura que ela executou, visto no log ou no XCom da task;
   - o log do controlador mostrando que, naquele momento, ainda havia tasks `queued`.

   Esse cruzamento mostra que as réplicas novas assumiram trabalho do pico, e não apenas que os containers foram criados.
6. **Comparação de tempos para o relatório:** o mesmo pico com 1 worker fixo e com escala automática, no formato da tabela de tempos do laboratório (Passo 9).

---

## 8. Relatório e PDF (ENT)

`docs/relatorio/relatorio-atividade-02.md` traz uma seção por etapa, cada uma com objetivo, comandos, saída de terminal e prints:

1. Arquitetura (diagrama Máquina 1 / Máquina 2 / controlador no host) e versões.
2. Carregamento da Máquina 1, depois o da Máquina 2 (prints separados).
3. 3 workers fixos: Flower, Graph e dados no banco.
4. Destruição dos workers.
5. Workers dinâmicos com 5 → redução para 2 sem derrubar serviços (IDs antes e depois).
6. Escala automática: abordagem, sinal, regras de subida e descida, alternativas (§6.5).
7. Pico: log do controlador, `ps`, Flower, Graph sem falhas, cruzamento das réplicas novas (§7.5) e validação da redução segura (§6.4).
8. Encerramento do ambiente: controlador → workers → núcleo, na ordem do Passo 10 do laboratório. O `down -v` é opcional e só entra depois que todas as evidências estiverem coletadas.

O Markdown é exportado para **um PDF** com `pandoc`, com os prints embutidos, e o PDF é versionado em `docs/relatorio/`. O comando de geração fica documentado no próprio relatório.

---

## 9. Ordem de execução e decisões a confirmar

**Ordem:**
1. Núcleo + inicialização idempotente do banco `calango`.
2. DAG validada com os 3 workers fixos (§5.1).
3. Etapas §5.2–§5.4.
4. `politica.py` + testes.
5. Controlador.
6. Validação da redução segura.
7. Pico.
8. Relatório e PDF.

**Decisão do autor sobre a periodicidade da DAG:** `schedule="@hourly"`, ancorado em `America/Sao_Paulo`, com `start_date` e `catchup=False`. O enunciado não fixa a frequência. Uma coleta diária não seria coerente com o cenário: os relatórios de vendas precisam chegar à área de crédito durante a operação, e o pico das 20h–23h só seria processado na manhã seguinte. Com a coleta de hora em hora:

- fora do pico, cada execução cabe em um worker, e o controlador mantém o mínimo;
- no pico, a capacidade cresce junto com a demanda.

Em produção, o pico viria de três fatores combinados:

- execuções frequentes que se sobrepõem;
- mais dados por execução;
- outras DAGs dividindo os mesmos workers.

O controlador não depende da frequência, porque mede as tasks `queued` e `running`, venham de onde vierem.

**Simulação do pico:** é exigida pelo enunciado e continua como em §7, porque é a forma de comprovar que a alocação dinâmica de workers funciona. A FakeStore devolve sempre o mesmo conjunto fixo de dados, então o volume real não aumenta à noite. As 5 execuções simultâneas com 20 s por captura reproduzem a demanda do pico de forma controlada e repetível. O relatório registra essa limitação.

**Demais decisões do autor:**

1. **PDF:** gerado com `pandoc` a partir do relatório em Markdown.
2. **Valores de operação do controlador:**

| Parâmetro | Valor |
|---|---|
| Intervalo de medição | 10 s |
| Janela de estabilização para reduzir | 60 s (6 ciclos) |
| `execution_timeout` | 2 min |
| `stop_grace_period` | 3 min |
| `WORKER_CONCURRENCY` | 2 |
| `MIN_WORKERS` / `MAX_WORKERS` | 1 / 5 |
