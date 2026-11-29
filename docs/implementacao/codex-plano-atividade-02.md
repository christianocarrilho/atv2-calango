# Plano de implementação — Atividade 02 · Calango Investimentos

**Autor:** Christiano Henrique Carrilho Lopes da Silva  
**Código de pessoa:** 1691353  
**Matrícula:** 262987

Este plano descreve a implementação e a validação da Atividade 02. A mesma DAG será usada nas três etapas para demonstrar as mudanças de capacidade com o mesmo pipeline.

O [enunciado da Atividade 02](../Atividade%2002%20-%20Airflow%20Distribuído.pdf) define a entrega. O [laboratório da Aula 4](../../../../Aula%204/Laboratório%20Encontro%2004%20-%20Airflow%20Distribuído.pdf) é a referência para a organização dos serviços.

## 1. Montar o ambiente distribuído

```text
atv2-calango/
├── README.md
├── airflow-scheduler/
│   ├── docker-compose-scheduler.yaml
│   ├── dags/
│   │   └── captura_fakestore.py
│   └── sql/
│       └── inicializar_banco_coleta.sql
├── airflow-workers/
│   ├── docker-compose-workers.yaml
│   └── docker-compose-workers-dynamic.yaml
├── autoscaler/
│   └── controlador.py
└── docs/
    ├── Atividade 02 - Airflow Distribuído.pdf
    ├── implementacao/
    │   └── codex-plano-atividade-02.md
    └── relatorio-atividade-02.pdf
```

| Caminho | Responsabilidade |
|---|---|
| `airflow-scheduler/docker-compose-scheduler.yaml` | Projeto Compose dos serviços centrais. Inicializa o Airflow, sobe scheduler, UI, Flower, Redis e PostgreSQL, e cria a rede compartilhada. |
| `airflow-scheduler/dags/` | Fonte única da DAG TaskFlow. O ambiente central e os dois modos de workers montam esse mesmo diretório. |
| `airflow-scheduler/sql/` | Inicialização do banco de coleta e das estruturas usadas pelas três capturas. |
| `airflow-workers/docker-compose-workers.yaml` | Configuração inicial com exatamente três workers fixos. |
| `airflow-workers/docker-compose-workers-dynamic.yaml` | Configuração alternativa do mesmo projeto Compose, com um serviço `airflow-worker` replicável e ligado à rede criada pelo ambiente central. Serve para a demonstração de 5 para 2 workers e para a escala automática. |
| `autoscaler/controlador.py` | Processo local que consulta os estados das tasks no Airflow e executa as operações de escala e remoção segura dos workers. É iniciado na etapa automática. |
| `README.md` e `docs/relatorio-atividade-02.pdf` | Comandos de execução no README e evidências das etapas no relatório final. |

Usar o PostgreSQL do ambiente com um banco separado para os dados coletados. Usar o Redis como broker do Celery. Subir primeiro os serviços centrais e depois os workers, registrando os dois carregamentos.

## 2. Implementar a DAG de captura

- Criar uma DAG TaskFlow com `@dag` e três tasks independentes com `@task`, uma para cada endpoint da FakeStore API (`/users`, `/products` e `/carts`). As chamadas do TaskFlow definem o grafo. As três capturas podem executar em paralelo.
- Cada task grava a própria resposta no PostgreSQL e retorna apenas um resumo pequeno, como a quantidade de registros gravados, pelo XCom automático.
- Configurar `start_date` com `pendulum` em `America/Sao_Paulo` e `catchup=False`. A data inicial e a periodicidade ficam como decisões de configuração, pois o enunciado não fixa esses valores.
- Permitir que cada captura simule cerca de 20 segundos de processamento no ensaio de pico. Configurar o Airflow para admitir pelo menos cinco runs simultâneas.

## 3. Demonstrar os modos fixo e replicável

| Etapa | Execução | Evidência |
|---|---|---|
| **3 workers fixos** | Subir o Compose fixo e executar a DAG. Em seguida, parar e remover apenas os containers dos workers. | Flower com três workers online, Graph com as três capturas concluídas, consulta ao banco e saída do terminal confirmando a remoção. |
| **5 → 2 workers** | Subir o Compose replicável com cinco workers. Após a execução terminar, reduzir para dois mantendo o ambiente central e os dois workers remanescentes em execução. | Flower com cinco e depois dois workers online. Registrar os IDs de container para comprovar que os serviços centrais e os dois workers remanescentes continuaram em execução. |

## 4. Automatizar a escala com redução segura

Implementar um controlador local separado da DAG. O Compose cria as réplicas e o controlador calcula a capacidade a partir das **tasks enfileiradas e em execução** da DAG. Contar ambas evita interpretar uma fila vazia como ociosidade enquanto os workers ainda estão processando.

- **Aumentar** quando houver mais trabalho do que slots disponíveis. Dividir o total de tasks enfileiradas e em execução pelos slots por worker, arredondar para cima e limitar a meta a **1–5 workers**. Criar as novas réplicas com `docker compose up --scale … --no-recreate`. [Docker Compose](https://docs.docker.com/reference/cli/docker/compose/up/)
- **Diminuir** após um intervalo contínuo de ociosidade. Enviar `SIGTERM` aos workers selecionados com `docker stop --timeout -1`, aguardar o encerramento normal do Celery e só então remover os containers. Validar que a imagem encaminha o sinal ao processo principal do worker. Uma task que começar entre a última medição e o envio do sinal deve terminar antes da remoção. [Docker Stop](https://docs.docker.com/reference/cli/docker/container/stop/) · [Entrypoint do Airflow](https://airflow.apache.org/docs/docker-stack/entrypoint.html) · [Encerramento do Celery](https://docs.celeryq.dev/en/stable/userguide/workers.html#warm-shutdown)

No relatório, comparar essa abordagem com a escala manual do Compose, que exige intervenção, e com o `--autoscale` do Celery, que ajusta os processos dentro de cada worker. A abordagem proposta ajusta a quantidade de containers e mantém a organização do laboratório. [Autoscaling do Celery](https://docs.celeryq.dev/en/stable/userguide/workers.html#autoscaling)

## 5. Validar o pico e entregar o PDF

1. Partir de **1 worker** e disparar **pelo menos 5 runs simultâneas**. Com cinco runs, são 15 tasks de captura. Ajustar a concorrência por worker para que o teste gere fila.
2. Registrar, com horários, a demanda observada, a meta calculada e os workers efetivamente online. Comprovar que a capacidade cresce durante o pico, permanece dentro de **1–5** e volta a **1** após a queda da demanda, sem comandos manuais de escala.
3. Validar em um ensaio específico o encerramento com uma captura ainda em execução no worker selecionado. O log deve mostrar a captura concluída antes da saída do container, e o Graph deve mostrar sucesso na primeira tentativa.
4. Reunir em **um PDF** os comandos e resultados de cada etapa, os prints dos carregamentos separados, o Graph do Airflow, a tela de workers ativos do Flower e os logs ou prints da subida e da descida automáticas. Incluir a política de escala e as alternativas consideradas. O Graph da execução do pico deve mostrar todas as tasks concluídas sem falha.
