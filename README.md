# Atividade 02 · Airflow distribuído

**Autor:** Christiano Henrique Carrilho Lopes da Silva · **Código de pessoa:** 1691353 · **Matrícula:** 262987

A Calango Investimentos precisa manter as coletas em dia quando a fila cresce. Este projeto usa **Airflow 2.10.3 com CeleryExecutor** para coletar usuários, produtos e carrinhos da FakeStore API em paralelo e gravá-los no PostgreSQL. Um controlador ajusta a capacidade de **1 a 5 workers** conforme a quantidade de tasks enfileiradas e em execução.

- [Relatório da Atividade 02 (PDF)](docs/relatorio/relatorio-atividade-02.pdf)
- [Anexo complementar · ensaio de duas horas (PDF)](docs/relatorio/ensaio-duas-horas/relatorio-ensaio-duas-horas.pdf)

## O que foi demonstrado

Execução completa de 05/12/2026, das 14:13 às 14:32 (America/Sao_Paulo), em ambiente limpo. Os números abaixo vêm do [relatório](docs/relatorio/relatorio-atividade-02.pdf), com prints em `docs/relatorio/prints/` (os de terminal são capturas reais da janela do Terminal.app) e saídas brutas em `docs/relatorio/evidencias-final/`.

| Etapa | Resultado observado |
|---|---|
| **3 workers fixos** | Run `etapa1_3_fixos`: as três capturas rodaram simultaneamente em `worker-1`, `worker-2` e `worker-3`, na tentativa 1. As tabelas receberam 10 usuários, 20 produtos e 7 carrinhos. Depois, os três containers foram removidos com o núcleo no ar. |
| **Workers dinâmicos de 5 para 2** | Com 5 réplicas, a run `etapa3_dinamico_5` usou três réplicas diferentes. A redução para 2 preservou os IDs e o uptime do núcleo e das réplicas `54588b88afda` e `d6ddea79ed12`, e removeu as outras três. |
| **Remoção com uma captura ativa** | A parada de `d6ddea79ed12` foi solicitada às 14:20:21, com `capturar_users` em execução. A captura terminou com sucesso na tentativa 1 às 14:20:32, e o worker saiu com código 0 às 14:20:35. |
| **Escala automática de 1 a 5 workers** | Cinco runs simultâneas disparadas às 14:21:56. O controlador registrou a expansão de 1 para 5 às 14:21:58. As quatro réplicas novas começaram a executar capturas às 14:22:06 e fizeram 12 das 15 capturas. As 20 tasks terminaram em sucesso na tentativa 1, e a capacidade desceu uma réplica por vez até 1, entre 14:23:33 e 14:25:28. |

## Ensaio complementar de duas horas

O caso da Black Friday motivou uma pergunta além do pico obrigatório: como a escala se comporta quando os picos se repetem e a demanda fica alta por mais tempo? O ensaio adicional alternou picos curtos, carga sustentada e uma janela para observar o retorno à capacidade mínima.

![Gráfico do ensaio de duas horas com três picos curtos, uma fase sustentada com cinco workers e retorno a um worker](docs/relatorio/ensaio-duas-horas/capacidade-e-demanda.png)

Foram **162 runs e 648 tasks concluídas na primeira tentativa**. Na primeira hora, os três picos atingiram cinco réplicas em 5–6 s na contagem do Docker. Na fase sustentada, os cinco workers dividiram 444 capturas, com **88 ou 89 por worker**. Depois da retirada da carga, o ambiente voltou a um worker com a fila vazia.

## Como funciona

O projeto Compose do núcleo reúne o scheduler, o webserver, o Flower, o Redis e o PostgreSQL. O projeto dos workers usa a rede compartilhada para consumir a fila do Celery. A [DAG TaskFlow](airflow-scheduler/dags/captura_fakestore.py) dispara as três capturas em paralelo e usa XCom para passar apenas recurso, contagem e hostname à task de consolidação. As respostas da API ficam nas tabelas do banco `calango`.

O [controlador](autoscaler/controlador.py) consulta a API do Airflow a cada 5 s. Com um slot por worker, a meta corresponde a `queued + running`, limitada a 1–5 workers. Quando a meta sobe, o Docker Compose adiciona réplicas. Após 30 s de capacidade excedente, o controlador consulta a demanda de novo e remove uma réplica ociosa. O Celery recebe `SIGTERM` e aguarda a conclusão de uma task que tenha iniciado antes da parada. O Flower mostra os workers online durante os ensaios.

## Como reproduzir

Os comandos abaixo partem da raiz do repositório. É preciso ter Docker com Compose, Python 3.10 ou posterior e as portas locais 8080 e 5555 livres.

```bash
cp airflow-scheduler/.env.example airflow-scheduler/.env
cp airflow-workers/.env.example airflow-workers/.env
```

Nos `.env`, use os mesmos valores de Fernet, chave do webserver e conexão PostgreSQL nos dois projetos. A senha do administrador deve começar com letra ou número, pois o inicializador interpreta um hífen inicial como opção de linha de comando.

```bash
docker compose -f airflow-scheduler/docker-compose-scheduler.yaml up -d
docker compose -f airflow-scheduler/docker-compose-scheduler.yaml ps -a
```

Acesse o [Airflow](http://127.0.0.1:8080) com a credencial do `.env` e abra o [Flower](http://127.0.0.1:5555) para acompanhar as réplicas.

### Três workers fixos

```bash
docker compose -f airflow-workers/docker-compose-workers.yaml up -d
docker compose -f airflow-workers/docker-compose-workers.yaml ps
```

Com os três workers online, despause a DAG `captura_fakestore` e dispare uma run com `{"tempo_processamento_s": 20}`. Veja no Graph o estado das tasks e nos logs ou XCom o hostname de cada captura. Após a run terminar, remova os workers fixos.

```bash
docker compose -f airflow-workers/docker-compose-workers.yaml down
```

### Workers dinâmicos de 5 para 2

```bash
docker compose -f airflow-workers/docker-compose-workers-dynamic.yaml up -d --scale airflow-worker=5
docker compose -f airflow-workers/docker-compose-workers-dynamic.yaml ps
```

Confirme os cinco workers online no Flower. Com a fila vazia e os workers ociosos, reduza para dois e compare os IDs dos containers antes e depois.

```bash
docker compose -f airflow-workers/docker-compose-workers-dynamic.yaml up -d --no-recreate --scale airflow-worker=2
docker compose -f airflow-workers/docker-compose-workers-dynamic.yaml ps
```

### Parada com captura ativa

Com duas réplicas e o controlador desligado, dispare uma run com 20 s simulados por captura. Identifique o container pelo hostname de uma task em `running` e use o mesmo procedimento de parada do controlador.

```bash
python3 autoscaler/controlador.py --remover ID_DO_CONTAINER
```

### Pico com escala automática

Parta de uma réplica online e inicie o controlador em um terminal. Se estiver repetindo o ensaio, aguarde a conclusão das runs anteriores antes de configurar a capacidade inicial.

```bash
docker compose -f airflow-workers/docker-compose-workers-dynamic.yaml up -d --no-recreate --scale airflow-worker=1
python3 autoscaler/controlador.py
```

Em outro terminal, longe da virada da hora para facilitar a leitura do pico, dispare cinco runs.

```bash
python3 scripts/disparar_pico.py --runs 5 --tempo 20
```

Acompanhe o Flower, o Grid do Airflow e o log `autoscaler/controlador.log`.

## Uso de IA

Este trabalho foi feito com a ajuda de modelos de IA, sob a minha supervisão. Usei o Claude (Anthropic) e o Codex (OpenAI) como assistentes.

- **Planejamento:** o Claude e o Codex escreveram, cada um, uma proposta de plano. Depois revisaram um plano único em rodadas: eu repassava os comentários de um para o outro e decidia os pontos em aberto.
- **Implementação e ensaios:** o Claude escreveu o código (compose, DAG, controlador de escala e script de pico), rodou os ensaios no meu computador, capturou os prints e as saídas de terminal e redigiu o relatório.
- **Meu papel:** defini o escopo e as prioridades, tomei as decisões de arquitetura e de escala, acompanhei a execução, revisei os resultados e aprovei cada mudança antes do merge.

A responsabilidade pelo conteúdo entregue é minha. Os números e as evidências do relatório vêm de execuções reais do ambiente descrito acima.
