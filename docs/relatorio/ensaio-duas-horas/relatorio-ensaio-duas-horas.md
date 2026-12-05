# Ensaio complementar de duas horas · Airflow distribuído

**Calango Investimentos · Atividade 02**  
**Aluno:** Christiano Henrique Carrilho Lopes da Silva · **Matrícula:** 262987

> Janela de observação em America/Sao_Paulo de 14:13:50 a 16:13:50 de 29/11/2026. A coleta final dos resultados terminou às 16:14:03. A base iniciou com um worker. A escala permaneceu automática durante o ensaio.

## Por que fiz este ensaio

O enunciado descreve uma Black Friday com volume oito vezes maior que o normal, concentrado entre 20h e 23h. Com dois workers fixos, houve tasks esperando mais de uma hora na fila. A partir desse problema, decidi acrescentar duas horas de observação para testar três situações: picos sucessivos, demanda próxima do limite de cinco workers por um período sustentado e retorno a uma réplica depois da retirada da carga.

Este anexo complementa o teste de cinco execuções simultâneas documentado no relatório principal. As duas horas foram uma janela escolhida para observar essas transições em laboratório. A carga foi simulada e a fase sustentada ocupou 54 minutos da janela.

## 1. Como a carga foi aplicada

Na primeira hora foram disparados três lotes curtos, com 3, 5 e 6 runs. Nas capturas, o tempo de processamento simulado foi de 20 s, 20 s e 25 s, respectivamente. Os intervalos permitiram observar a resposta e o retorno à capacidade mínima entre eventos.

Da marca de 60 a 114 minutos, o ensaio ofereceu lotes de quatro runs a cada 85 s, sujeito ao limite de oito runs do próprio ensaio ainda pendentes. Cada captura simulou 35 s de processamento. Os últimos seis minutos ficaram reservados para concluir as coletas e observar a descida. A DAG manteve sua programação horária. Runs agendadas podem aparecer na série global da fila. As tabelas de resultados contabilizam as runs identificadas pelo prefixo do ensaio.

## 2. Capacidade, demanda e picos curtos

![Série temporal da capacidade, da fila e das tasks em execução](capacidade-e-demanda.png)

*Amostras do Docker e da API do Airflow coletadas aproximadamente a cada 5 s. A área central representa a janela de carga sustentada.*

| Minuto do disparo | Runs | Máximo de workers | Tempo até o máximo | Tempo até voltar a 1 | Maior fila |
|---|---:|---:|---:|---:|---:|
| 3 | 3 | 5 | 6 s | 187 s | 8 |
| 22 | 5 | 5 | 5 s | 217 s | 14 |
| 41 | 6 | 5 | 5 s | 243 s | 14 |

Os tempos da tabela usam a conclusão do disparo do lote como referência e a primeira amostra observada para cada evento. A série conta réplicas existentes no Docker. As capturas do Flower registram as réplicas efetivamente online nos momentos fotografados.

## 3. Resultados das coletas

| Período | Runs | Runs em sucesso | Fila mediana | Fila p95 | Execução p95 |
|---|---:|---:|---:|---:|---:|
| Pico no minuto 3 | 3 | 3 | 11,2 s | 32,6 s | 21,4 s |
| Pico no minuto 22 | 5 | 5 | 16,8 s | 54,2 s | 21,2 s |
| Pico no minuto 41 | 6 | 6 | 13,7 s | 64,2 s | 26,2 s |
| Carga sustentada | 148 | 148 | 18,3 s | 55,1 s | 35,8 s |

A espera na fila é a diferença entre o registro de enfileiramento e o início da task. O tempo de execução vai do início ao fim da task. O p95 indica o limite observado para pelo menos 95% das amostras disponíveis.

- Estados das runs: **success 162**.
- Estados das tasks: **success 648**.
- Tentativas registradas: tentativa 1: 648.
- Limites observados: **1 a 5 workers**, até **14 tasks enfileiradas** e **6 runs do ensaio pendentes**.
- Durante a janela sustentada, o Docker registrou **cinco workers em aproximadamente 99,8% do tempo**. Em **80,4% das amostras** dessa janela, havia cinco tasks em execução e fila positiva, com cinco workers. O controle registrou 4 ações de subida e 16 de descida no ensaio.

### Capturas concluídas por worker

| Hostname | Total no ensaio | Durante a carga sustentada |
|---|---:|---:|
| e487da6f0fa8 | 98 | 89 |
| 6d9b76a61a4e | 89 | 89 |
| eda804522d64 | 89 | 89 |
| 740ace134917 | 89 | 89 |
| 0394aee1621d | 88 | 88 |
| ccd14904520f | 4 | 0 |
| d6df8acece70 | 4 | 0 |
| e7877bbb9ba3 | 3 | 0 |
| 64589cd825fc | 3 | 0 |
| ef3a9f85bf76 | 3 | 0 |
| 97cc31c51fcb | 3 | 0 |
| 8e66097f4582 | 3 | 0 |
| 65a72e6c68d2 | 3 | 0 |
| 2c7f00728256 | 2 | 0 |
| 0a430e5b0bff | 2 | 0 |
| ee9c00ecbbd6 | 2 | 0 |
| 43df48d45221 | 1 | 0 |

## 4. Análise final

Na primeira hora, os três picos atingiram cinco réplicas em 5–6 s na contagem do Docker e voltaram a uma em 3 min 07 s a 4 min 03 s após cada disparo. O retorno mais longo ocorreu no lote de seis runs, que também simulou cinco segundos adicionais em cada captura. Ao longo do ensaio, a mediana da espera em fila foi **16,9 s** e o p95 foi **55,1 s**. O teto de cinco workers limita a vazão quando há mais de cinco tasks prontas simultaneamente. Nessa situação, o trabalho excedente espera um slot.

Na segunda hora, 148 runs produziram 444 capturas bem-sucedidas, distribuídas de forma equilibrada entre cinco workers, com 88 ou 89 capturas por worker. Hostnames distintos podem corresponder a réplicas substituídas em momentos diferentes. A análise de capacidade simultânea usa a contagem do Docker na série temporal. Nessa fase, a fila chegou a **11 tasks** e o p95 de espera foi **55,1 s**. As 444 capturas representam 15,540 segundos de processamento simulado. Divididos pela janela de 54 minutos, equivalem a cerca de **4,8 slots de carga oferecida**, diante do teto de cinco. As amostras registraram em média **95,5% dos cinco slots ocupados**. O limite de oito runs pendentes não chegou a ser atingido: o máximo observado foi de **6 runs pendentes**, tanto no ensaio inteiro quanto na carga sustentada.

Ao fim da janela, havia **um worker e nenhuma task enfileirada ou em execução**. Os registros de medição, disparo ou controlador com erro somaram **0**. A primeira amostra com um worker e demanda zero foi observada **2 min 58 s após a janela de carga sustentada**. Os intervalos e a latência medidos incluem o tempo artificial por captura e as condições deste ambiente local. O ensaio não reproduz a duração nem o volume real da Black Friday.

### 4.1 Tempo de réplica em relação a cinco workers fixos

Integrando a contagem de réplicas em `amostras.csv`, o controlador manteve em média **3,12 workers** nas duas horas e **1,51 worker** na primeira hora. Isso equivale a cerca de **38% menos tempo de réplica** em duas horas e **70% menos** na primeira hora, em relação a manter cinco workers ligados pelo mesmo período. Custos monetários e diferenças de vazão exigiriam medições próprias.

As novas réplicas iniciaram sua primeira task cerca de **8 a 9 s** após cada registro de subida. Sob a carga sustentada oferecida, dois slots seriam insuficientes para acompanhar o ritmo dos lotes. Em um ensaio finito, a fila acumulada levaria mais tempo para esvaziar. A magnitude dessa diferença ficou fora da medição.

### 4.2 Comportamento do controlador

O log registra 4 subidas e 16 descidas, exatamente 1 → 5 → 1 em cada um dos quatro episódios, sem oscilação e sem nenhuma descida durante a carga sustentada. As 16 remoções escolheram réplicas ociosas e cada uma saiu em 1,9 a 2,5 s com código 0. A limitação declarada no plano (subida bloqueada enquanto uma parada espera até 180 s) não chegou a ocorrer.

### 4.3 Evoluções possíveis

- **Prioridade da `consolidar`.** A task dura cerca de 0,07 s, mas espera em mediana cerca de 10 s na fila atrás de capturas de runs mais novas, o que contribui para a duração mediana de 83,9 s por run na fase sustentada, do início ao fim da run. Aumentar a prioridade de `consolidar` pode reduzir o tempo até a conclusão da run. O efeito sobre as capturas que também disputam slots precisaria ser medido.
- **Descida mais rápida após picos curtos.** Hoje a volta a um worker leva cerca de 3 min, uma réplica por janela de 30 s (decisão D4). Remover várias réplicas ociosas de uma vez encurtaria esse tempo, com menos tempo para observar se a demanda volta entre remoções.
- **Teto de cinco workers.** Limitou a capacidade quando as cinco tasks em execução conviviam com fila. O limite segue o enunciado.

## 5. Evidências visuais

![Flower antes do primeiro lote.](00-flower-base.png)

*Flower antes do primeiro lote.*

![Capacidade online no Flower durante o pico curto.](03-flower-pico.png)

*Capacidade online no Flower durante o pico curto.*

![Capacidade online no Flower durante o pico curto.](22-flower-pico.png)

*Capacidade online no Flower durante o pico curto.*

![Capacidade online no Flower durante o pico curto.](41-flower-pico.png)

*Capacidade online no Flower durante o pico curto.*

![Capacidade online no Flower durante o período de carga sustentada.](60-flower-carga.png)

*Capacidade online no Flower durante o período de carga sustentada.*

![Capacidade online no Flower durante o período de carga sustentada.](75-flower-carga.png)

*Capacidade online no Flower durante o período de carga sustentada.*

![Capacidade online no Flower durante o período de carga sustentada.](90-flower-carga.png)

*Capacidade online no Flower durante o período de carga sustentada.*

![Capacidade online no Flower durante o período de carga sustentada.](105-flower-carga.png)

*Capacidade online no Flower durante o período de carga sustentada.*

![Graph de uma execução do ensaio.](99-airflow-graph.png)

*Graph de uma execução do ensaio.*

![Grid do Airflow ao fim do ensaio.](99-airflow-grid.png)

*Grid do Airflow ao fim do ensaio.*

![Flower após a retirada da carga.](99-flower-retorno.png)

*Flower após a retirada da carga.*

## 6. Registros para conferência

Os arquivos `eventos.jsonl`, `amostras.csv`, `controlador.log` e `resultados.json` registram, respectivamente, os lotes, as medições, as decisões de escala e os resultados de cada task.

Trechos do controlador no início da primeira expansão e na última contração:

```text
2026-11-29 14:16:55 INFO queued=8 running=1 total=9 meta=5 atual=1 | subiu 1 -> 5 | containers: 2c7f00728256,43df48d45221,ee9c00ecbbd6,0a430e5b0bff
queued=0 running=0 total=0 meta=1 atual=2 | desceu 2 -> 1 (removido calango-workers-airflow-worker-2 / 6d9b76a61a4e)
```
