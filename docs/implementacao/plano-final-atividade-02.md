# Plano final · Atividade 02 · Airflow Distribuído (Calango Investimentos)

**Autor:** Christiano Henrique Carrilho Lopes da Silva
**Código de pessoa:** 1691353
**Matrícula:** 262987
**Status:** fechado para implementação. Claude e Codex concordam com D1–D10 e com os três ajustes da rodada 3 em §6.1–§6.3. Consolidado a partir do [plano do Claude](claude-plano-atividade-02.md) e do [plano do Codex](codex-plano-atividade-02.md). Decisões registradas na §9.

**Diretriz do plano.** Cumprir tudo o que o [enunciado](../Atividade%2002%20-%20Airflow%20Distribuído.pdf) pede. O esforço vai para a orquestração no Airflow e, sobretudo, para a **distribuição dos workers**: quem executa cada task, como a capacidade sobe e desce, e a prova de que nada se perde. Arquitetura, banco e código ficam no "arroz com feijão": a organização do [laboratório da Aula 4](../../../../Aula%204/Laboratório%20Encontro%2004%20-%20Airflow%20Distribuído.pdf), um script por função e nenhuma camada extra.

---

## 1. Rastreabilidade do enunciado

| # | Exigência | Onde | Evidência no PDF |
|---|---|---|---|
| E1 | Capturar `users`, `products` e `carts` da FakeStore API | §3 | Graph + `SELECT count(*)` nas 3 tabelas |
| E2 | Armazenar no banco de dados | §2 | Consulta às tabelas |
| E3 | Paralelizar as 3 capturas | §3, §5.1 | Gantt com as 3 capturas sobrepostas, cada uma em um worker |
| E4 | `CeleryExecutor` com **3 workers fixos** | §5.1 | Carregamentos separados, Flower com 3 online, Graph |
| E5 | Parar e destruir os workers | §5.2 | Saída do `down` + `docker ps -a` vazio para os workers |
| E6/E7 | Workers dinâmicos, subindo com **5** | §5.3 | `ps` + Flower com 5 online |
| E8 | **Sem derrubar os serviços**, reduzir para **2** | §5.4 | IDs e uptime antes/depois |
| E9 | Escala automática entre **1 e 5**, sem intervenção | §6 | Log do controlador 1 → 5 → 1 + Flower |
| E10 | Ajuste **sem perda de trabalho** | §6.3, §5.5 | Graph sem falhas, todas as tasks na tentativa 1 |
| E11 | Pico: **≥ 5 runs simultâneas**, ~20 s por captura | §7 | Grid com 5 runs + log |
| E12 | Descrever a abordagem e as alternativas | §6.4 | Seção do relatório |
| R1–R3 | TaskFlow, XCom via `return`, `pendulum` `America/Sao_Paulo` + `start_date` + `catchup=False` | §3 | Código da DAG + aba XCom |
| ENT | Relatório por etapa em um PDF, com prints de UIs e terminais | §8 | PDF |

---

## 2. Estrutura e ambiente

Dois projetos Docker Compose no mesmo host, como no laboratório: **núcleo** (Máquina 1) e **workers** (Máquina 2). O controlador de escala é um script Python no host.

```text
atv2-calango/
├── README.md                                # como reproduzir cada etapa
├── airflow-scheduler/                       # núcleo · projeto calango-scheduler
│   ├── docker-compose-scheduler.yaml        # postgres, redis, airflow-init, scheduler, webserver, flower
│   ├── .env.example                         # a cópia .env não é versionada
│   ├── dags/captura_fakestore.py            # DAG única, usada em todas as etapas
│   └── sql/init-calango.sql                 # cria o banco calango e as 3 tabelas
├── airflow-workers/                         # workers · projeto calango-workers
│   ├── docker-compose-workers.yaml          # 3 workers fixos (worker-1..3)
│   ├── docker-compose-workers-dynamic.yaml  # 1 serviço airflow-worker replicável
│   └── .env.example
├── autoscaler/controlador.py                # mede, decide, escala e registra em log
├── scripts/disparar_pico.py                 # cria N runs simultâneas via API REST
└── docs/relatorio/                          # relatorio-atividade-02.md + prints → PDF
```

- **Versões:** as do laboratório: `apache/airflow:2.10.3`, `postgres:13`, `redis:7.2`, sem build próprio (a imagem já traz `requests` e o provider PostgreSQL).
- **Isolamento:** projetos `calango-scheduler` e `calango-workers`, containers com prefixo `calango-`, rede `calango-scheduler_airflow-net` criada pelo núcleo e usada como externa pelos workers. O ambiente da Aula 4 precisa estar parado, porque as portas são as mesmas.
- **Banco de dados:** um banco `calango` no mesmo PostgreSQL dos metadados do Airflow. O `sql/init-calango.sql` é montado em `/docker-entrypoint-initdb.d/` e roda na primeira subida, com o volume novo do Calango. Sem serviço extra de inicialização.
- **Tabelas `users`, `products`, `carts`:** `id` (PK, o ID da API), `dados JSONB`, `run_id`, `coletado_em TIMESTAMPTZ`. Gravação com `INSERT … ON CONFLICT (id) DO UPDATE`, que aguenta runs concorrentes sem duplicar linhas.
- **Conexão:** `AIRFLOW_CONN_CALANGO_POSTGRES` no `.env` do núcleo **e** dos workers, porque as tasks rodam nos workers. Acesso com `PostgresHook`.
- **API REST:** `AIRFLOW__API__AUTH_BACKENDS=airflow.api.auth.backend.basic_auth,airflow.api.auth.backend.session` no núcleo, para o controlador e o script de pico usarem o admin local do `.env`. Publicar webserver e Flower apenas em `127.0.0.1`. Ler as credenciais do ambiente local e omiti-las dos logs e prints.

---

## 3. DAG `captura_fakestore`

```text
capturar_users ─────┐
capturar_products ──┼──▶ consolidar
capturar_carts ─────┘
```

- **TaskFlow (R1):** `@dag` e `@task`. As três capturas são chamadas independentes e `consolidar(users, products, carts)` recebe os três retornos. As dependências saem das chamadas, sem `>>`.
- **Captura:** uma função `_capturar(recurso)` faz `requests.get(f"https://fakestoreapi.com/{recurso}", timeout=30)`, valida o status, grava no banco e dorme `tempo_processamento_s`.
- **XCom (R2):** cada captura retorna só `{"recurso": recurso, "registros": quantidade, "worker": socket.gethostname()}`. O hostname é a evidência de **qual worker executou cada task**. `consolidar` registra no log a distribuição recebida.
- **Agendamento (R3):** `start_date=pendulum.datetime(2026, 11, 1, tz="America/Sao_Paulo")`, `catchup=False`, `schedule="@hourly"`. Fuso padrão e da UI também em `America/Sao_Paulo`.
- **Parâmetro `tempo_processamento_s`** (`Param`, padrão 0). O script de pico e o ensaio dos 3 fixos passam 20.
- **Limites:** `max_active_runs=5`, `max_active_tasks=20`, paralelismo global e pool com pelo menos 20 slots, `execution_timeout=2 min` em `default_args` e `retries=0`. O Graph e os logs de sucesso na primeira tentativa são a evidência do ensaio.

---

## 4. Configuração dos workers (o núcleo da atividade)

Um bloco comum (`x-worker-common`) nos dois arquivos de workers:

| Configuração | Valor | Por quê |
|---|---|---|
| `command` | `["celery", "worker"]` | Worker Celery do Airflow |
| `AIRFLOW__CELERY__WORKER_CONCURRENCY` | **1** | Um slot por worker. Nos 3 fixos, cada captura cai em um worker diferente, e a distribuição fica visível. No pico, a demanda é medida direto em workers. |
| `AIRFLOW__CELERY__WORKER_PREFETCH_MULTIPLIER` | 1 | Limita o prefetch a uma mensagem por slot. |
| `AIRFLOW__CELERY__TASK_ACKS_LATE` | `"True"` | Explicita o padrão documentado no provider Celery 3.8.3. A confirmação da mensagem ocorre ao final da execução. |
| `DUMB_INIT_SETSID` | `"0"` | O `SIGTERM` vai só para o processo principal do Celery, que faz *warm shutdown*: para de consumir e espera a task em andamento terminar. Sem isso a task morre junto, como no Passo 8 do laboratório. ([Entrypoint do Airflow](https://airflow.apache.org/docs/docker-stack/entrypoint.html), [Celery: stopping the worker](https://docs.celeryq.dev/en/stable/userguide/workers.html#stopping-the-worker)) |
| `stop_grace_period` | `3m` | Dá ao Celery 3 min para encerrar, com margem sobre o limite de 2 min da task. Uma saída forçada invalida o ensaio. |
| `restart` | `unless-stopped` | Um container parado pelo controlador não volta sozinho. |

- **Fixo:** três serviços `airflow-worker-1..3` com `hostname: worker-N`.
- **Dinâmico:** um serviço `airflow-worker` sem `container_name` nem `hostname`. Usar `AIRFLOW__CORE__HOSTNAME_CALLABLE=socket.gethostname` nos workers para alinhar o campo `hostname` da API com o XCom. Cruzar esse valor com `docker inspect` (`.Config.Hostname`) das réplicas. Isso liga task → réplica → container.

---

## 5. Etapas manuais

Comandos sempre com `-f` explícito. O núcleo sobe antes, porque cria a rede.

### 5.1 Núcleo + 3 workers fixos (E3, E4)
1. `docker compose -f docker-compose-scheduler.yaml up -d` e `ps -a` → print do carregamento do núcleo (`airflow-init` em `Exited (0)`).
2. `docker compose -f docker-compose-workers.yaml up -d` e `ps` → print do carregamento dos workers, separado.
3. Flower com 3 workers **Online**. Disparar a DAG com `tempo_processamento_s=20`.
4. Evidências: Graph em sucesso, Gantt com as 3 capturas sobrepostas, XCom com `worker-1`, `worker-2` e `worker-3`, e `SELECT count(*)` nas 3 tabelas.

### 5.2 Destruir os workers (E5)
`docker compose -f docker-compose-workers.yaml down`, depois `docker ps -a --filter label=com.docker.compose.project=calango-workers` vazio. Print do núcleo ainda de pé e do Flower com os 3 **Offline**.

### 5.3 Dinâmico com 5 (E6, E7)
`docker compose -f docker-compose-workers-dynamic.yaml up -d --scale airflow-worker=5`, `ps` e Flower com 5 online. Uma execução da DAG para mostrar as capturas espalhadas entre as réplicas.

### 5.4 Reduzir para 2 sem derrubar nada (E8)
Com a DAG ociosa e o controlador desligado:
1. `docker ps --format '{{.ID}} {{.Names}} {{.Status}}'` antes.
2. `docker compose -f docker-compose-workers-dynamic.yaml up -d --no-recreate --scale airflow-worker=2`.
3. Mesmo `docker ps` depois: núcleo e 2 workers com os mesmos IDs e uptime, 3 containers removidos. Flower com 2 online.

### 5.5 Ensaio de remoção com task em execução (E10)
Com 2 réplicas, disparar uma run de 20 s, localizar pelo `hostname` a réplica que está executando uma captura e rodar nela o **mesmo procedimento de remoção do controlador** (`python3 autoscaler/controlador.py --remover <container>`). Evidências: horário do pedido de parada enquanto a task está `running`, captura concluída em sucesso na tentativa 1, saída do container depois do fim da task, Graph sem falhas.

---

## 6. Escala automática (E9, E10, E12)

`autoscaler/controlador.py`: um arquivo, biblioteca padrão do Python (`urllib`, `json`, `subprocess`, `logging`), rodando no host com o Docker CLI. Laço a cada **5 s**.

### 6.1 Sinal de decisão
**Demanda = task instances `queued` + `running` na fila `default`**, via `POST /api/v1/dags/~/dagRuns/~/taskInstances/list` com `state: ["queued", "running"]` e `queue: ["default"]`. Usar `total_entries` para a meta e solicitar `page_limit: 100`. A lista traz estado e hostname de cada task retornada. Se a resposta estiver truncada, a subida ainda usa o total e a descida espera uma amostra completa. [Endpoint batch na versão 2.10.3](https://github.com/apache/airflow/blob/2.10.3/airflow/api_connexion/endpoints/task_instance_endpoint.py)

- `queued` é o trabalho esperando vaga, o atraso da Black Friday.
- `running` ocupa vaga agora. Contar só a fila faria o controlador reduzir enquanto os workers ainda processam.

**Meta** = `min(5, max(1, ceil(demanda / WORKER_CONCURRENCY)))`. É a mesma fórmula do chart Helm oficial com KEDA ([Airflow Helm Chart: KEDA](https://airflow.apache.org/docs/helm-chart/stable/keda.html)), aqui lida pela API pública em vez do banco interno.

**Atual** = réplicas em execução ou iniciando do serviço `airflow-worker`. Consultar o Docker com os labels do projeto e serviço. Contar réplicas iniciando para evitar pedidos duplicados. O controlador decide só com API do Airflow e Docker. O Flower serve de evidência visual da capacidade online e não entra na decisão.

### 6.2 Quando sobe e quando desce

| Situação | Ação |
|---|---|
| `meta > atual` | **Sobe na hora:** `docker compose -f airflow-workers/docker-compose-workers-dynamic.yaml up -d --no-recreate --scale airflow-worker=<meta>`. As réplicas existentes não são recriadas. |
| `meta < atual` por **30 s seguidos** | **Desce uma réplica** pelo procedimento de §6.3 e reinicia a janela após a saída. Se a demanda seguir abaixo da capacidade, repete até atingir a meta. Do quinto ao primeiro worker, são cerca de 2 min após o fim da demanda, mais o tempo de parada. |
| `meta ≥ atual` em qualquer ciclo | Zera a janela de descida. |
| Erro de consulta à API ou ao Docker | Registra o erro e zera a janela de descida. Falhas em comandos de remoção seguem a §6.3. |
| Remoção em andamento | O laço aguarda a operação terminar, registra o resultado e volta a medir. Uma ação Docker por vez. Enquanto uma parada espera uma task (até 180 s), não há subida. É uma limitação aceita para a demonstração, que tem um único pico, e fica registrada no relatório. |

### 6.3 Remoção segura de uma réplica
1. Reconsultar a demanda. Se `meta >= atual`, a amostra estiver incompleta ou algum hostname de task ativa não puder ser associado às réplicas, adiar a remoção. Um hostname sem réplica correspondente é registrado no log com o valor recebido, para que um descasamento de formato apareça já no ensaio de §5.5 e não trave a descida em silêncio no pico.
2. Na escala automática, escolher uma réplica que não apareça entre as tasks `running`, preservando pelo menos uma. Se nenhuma estiver disponível, esperar o próximo ciclo. O `--remover <id>` reaproveita a função de parada no ensaio com task ativa. Esse modo roda com o laço desligado, valida os labels do container e exige que reste outro worker.
3. Executar `docker stop --timeout 180 <id>` e consultar a saída com `docker wait <id>`. Se o container saiu com código 0, executar `docker rm <id>`. O *warm shutdown* protege a task que comece entre a consulta e o envio do sinal.
4. Se a parada, a verificação ou a remoção falhar, encerrar o controlador com erro e preservar o container para diagnóstico. Inspecionar o estado antes de relançar o script. Isso evita que um ciclo de subida faça o Compose reutilizar imediatamente o container da parada malsucedida.

Cada ciclo grava uma linha de log no terminal e em `autoscaler/controlador.log`: horário, `queued`, `running`, meta, atual, ação e containers afetados. Esse log é a evidência principal de E9.

### 6.4 Alternativas consideradas (vai para o relatório)

| Alternativa | Por que não |
|---|---|
| `--scale` manual (Passo 9 do laboratório) | Depende de um operador, o enunciado pede sem intervenção. |
| `celery worker --autoscale` | Ajusta processos dentro de um worker, não a quantidade de workers. O container continua ligado e o custo ocioso continua. |
| CPU / Kubernetes HPA | Captura é I/O e espera. A fila cresce sem a CPU subir. |
| Só o tamanho da fila no Redis | Ignora as tasks em execução e acopla ao formato interno do Kombu. |
| Reduzir com `--scale` menor | O Compose remove as réplicas de número mais alto, ocupadas ou não. |
| `docker stop` sem limite | Uma task travada prenderia o controlador e ele pararia de reagir. |
| Controlador em container com o socket do Docker | Dá acesso equivalente a root ao container, sem ganho para a atividade. |
| KEDA + Kubernetes | É a referência de produção e usa a mesma fórmula, mas troca a plataforma da disciplina. Fica como evolução. |

---

## 7. Simulação do pico (E9, E10, E11)

1. **Início:** núcleo de pé, dinâmico com **1** réplica, controlador ligado (`python3 autoscaler/controlador.py`). Print do Flower com 1 online. Imagens já baixadas.
2. **Disparo:** `python3 scripts/disparar_pico.py --runs 5 --tempo 20` cria 5 runs em paralelo pela API, cada uma com `dag_run_id` e `logical_date` distintos e `conf: {"tempo_processamento_s": 20}`. Disparar longe da virada da hora, para o `@hourly` não somar demanda.
3. **Conta esperada:** 15 capturas de 20 s + 5 consolidações. Demanda 15 → meta 5 (teto). Com 5 slots, 15 capturas equivalem a 3 ondas em condições ideais. A distribuição real depende da entrada dos workers e das consolidações. A descida começa quando a meta fica abaixo da capacidade observada por 30 s.
4. **Evidências:**
   - log do controlador com 1 → 5 → 4 → 3 → 2 → 1 e horários;
   - `docker compose … ps` nos momentos 1, 5 e 1;
   - Flower com 5 online no pico e 1 depois;
   - Grid com as 5 runs simultâneas e Graph de cada uma sem falhas, tentativa 1;
   - **distribuição:** tabela no relatório com o hostname de cada captura (XCom), mostrando que réplicas criadas durante o pico executaram capturas enquanto o log ainda tinha tasks `queued`.

---

## 8. Relatório e PDF (ENT)

`docs/relatorio/relatorio-atividade-02.md`, uma seção por etapa (objetivo, comando, saída, prints), exportado para **um PDF** pelo editor Markdown ou navegador com preview e impressão em PDF. Conferir o método com um print de amostra antes dos ensaios. Conteúdo:

1. Arquitetura (núcleo, workers, controlador no host) e versões.
2. Carregamento do núcleo e dos workers, separados.
3. 3 workers fixos: Flower, Graph, Gantt, distribuição por hostname, dados no banco.
4. Destruição dos workers.
5. Dinâmico 5 → 2 sem derrubar serviços.
6. Ensaio de remoção com task em execução.
7. Escala automática: sinal, regras de subida e descida, alternativas.
8. Pico: log, `ps`, Flower, Grid/Graph sem falhas, tabela de distribuição.

Prints registrados durante a execução de cada etapa, não no fim.

---

## 9. Decisões da revisão

| # | Decisão | Justificativa |
|---|---|---|
| D1 | Um slot por worker | Facilita ver as três capturas em workers distintos e mantém fila durante a entrada das réplicas do pico. |
| D2 | SQL em `/docker-entrypoint-initdb.d/` | O ambiente Calango começa com volume próprio. Se o volume já existir sem o banco, executar o SQL manualmente após conferir o estado. |
| D3 | Um script de controle | Validar com o ensaio de remoção durante captura e o pico completo. |
| D4 | Uma remoção a cada 30 s contínuos de capacidade excedente | A descida acompanha a demanda e o log mostra cada redução. |
| D5 | `docker stop --timeout 180` e `stop_grace_period: 3m` | O ensaio confirma a parada graciosa e a ordem real dos eventos. |
| D6 | Escolher réplica ociosa na escala automática | Validar o mapeamento com o hostname do Docker. O modo de ensaio cobre uma réplica ocupada. |
| D7 | Admin local do `.env` para os dois scripts | Uma credencial para o ambiente de demonstração, com a API acessível pelo loopback do host. |
| D8 | Coleta horária | Mantém registros disponíveis ao longo da operação e permite um pico controlado fora da virada da hora. |
| D9 | Preview e impressão em PDF | O `pandoc` não está no PATH do ambiente consultado. Validar prints e paginação antes da entrega. |
| D10 | Filtro `queue` e `task_acks_late=True` confirmados nas fontes | O endpoint usa `queue` na 2.10.3. As constraints 2.10.3 para Python 3.12 listam o provider Celery 3.8.3, cuja configuração documenta o padrão `True`. Na implementação, conferir o provider instalado, executar `airflow config get-value celery task_acks_late` no worker e testar a chamada batch com uma task ativa. [Constraints](https://raw.githubusercontent.com/apache/airflow/constraints-2.10.3/constraints-3.12.txt) · [Provider Celery 3.8.3](https://airflow.apache.org/docs/apache-airflow-providers-celery/3.8.3/configurations-ref.html#task-acks-late) |

---

**Rodada 3 (Claude):** de acordo com D1–D10 como estão. Ajustes feitos só para deixar o comportamento explícito: o Flower não entra na decisão (§6.1), uma parada em andamento bloqueia a subida e isso é uma limitação declarada (§6.2), e um hostname não associado é registrado no log (§6.3). 

**Fechamento (Codex):** os três ajustes da rodada 3 foram aceitos. D1–D10 seguem como aprovadas.

---

## 10. Ordem de trabalho para hoje

1. Núcleo + banco + DAG. Subir os 3 fixos e só avançar com captura paralela, 3 tabelas preenchidas e Graph verde (§5.1). Prints na hora.
2. Destruir os fixos e fazer o dinâmico 5 → 2 (§5.2–§5.4).
3. Controlador, começando pelo `--remover` e pelo ensaio de §5.5.
4. Laço completo do controlador e pico (§7). Se as réplicas demorarem a ficar online, conferir saúde e recursos antes de repetir. Se precisar, aumentar um pouco o tempo simulado e registrar.
5. Relatório, PDF único e conferência da legibilidade dos prints.
