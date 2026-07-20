# Fase 5 — Orquestração com Airflow

## Objetivo

Até agora, todo job Spark (Fases 2 e 4) foi disparado manualmente por você, entrando no container e rodando um script. Essa fase substitui isso por agendamento automático: o Airflow decide quando cada job roda, mostra visualmente as dependências entre eles, reexecuta em caso de falha, e alerta se o streaming da Fase 3 parar de crescer.

## Decisão de arquitetura: Airflow "enxuto" (sem Celery/Redis)

A maioria dos tutoriais de Airflow usa `CeleryExecutor` (fila distribuída com Redis, múltiplos workers) — overkill pra um projeto rodando numa máquina só. Vamos usar **`LocalExecutor`**: roda tarefas em paralelo na mesma máquina, sem precisar de fila externa. Ainda assim, o Airflow exige um banco relacional "de verdade" pra guardar seu próprio estado (histórico de execuções, agendamentos) — `SQLite` só é suportado pelo `SequentialExecutor` (uma tarefa por vez, bom só pra teste rápido). Então: mais um serviço novo no `docker-compose.yml`, um **Postgres dedicado ao Airflow** (não é o mesmo Postgres de nenhum outro serviço — o Airflow precisa do seu próprio schema).

**Serviços novos:**
- `postgres`: banco de metadata do Airflow
- `airflow-init`: roda uma vez, inicializa o schema do banco e cria o usuário admin
- `airflow-webserver`: interface visual (porta `8081` — a `8080` já está com o Kafbat UI)
- `airflow-scheduler`: processo que efetivamente decide quando rodar cada DAG

**Variáveis de ambiente centrais** (confirmei na documentação atual antes de escrever):
```
AIRFLOW__CORE__EXECUTOR: LocalExecutor
AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg2://airflow:airflow@postgres/airflow
```

## Uma armadilha que você já conhece bem (e vai encontrar de novo aqui)

Lembra dos problemas de permissão que tivemos com o volume do Nessie e o cache do Spark (arquivos criados como `root`, processo rodando como outro usuário)? O Airflow tem exatamente esse mesmo risco com os volumes de `dags/`, `logs/`. A comunidade documenta isso com uma variável `AIRFLOW_UID` — você define no `.env` o UID do seu próprio usuário no WSL (`id -u` no terminal), e passa isso como build/runtime arg pro container rodar com o mesmo UID que o dono dos arquivos no host. Configure isso **antes** de subir os containers pela primeira vez, não depois — evita repetir a dança de `chown` manual que já fizemos duas vezes nesse projeto.

## A parte mais delicada: como o Airflow aciona jobs que rodam dentro do container `spark`

Isso merece atenção — é o "Kafka KRaft" desta fase.

**O problema:** seus scripts Python (bronze_reference_load.py, silver_flights_clean.py, etc.) dependem de tudo que já configuramos no container `spark` — os jars do Iceberg/Nessie baixados no cache, o `PYTHONPATH`, as variáveis de ambiente. O Airflow roda em containers **separados**. Ele não tem acesso a nada disso por padrão.

**A solução mais simples, evitando duplicar toda aquela configuração:** fazer o Airflow **comandar o container `spark` já existente**, em vez de tentar recriar o ambiente Spark dentro do próprio Airflow. Duas formas de fazer isso:

1. **Via `docker exec` por linha de comando** — exigiria instalar o CLI do Docker dentro da imagem do Airflow (que não vem com isso por padrão), o que significa customizar a imagem.
2. **Via SDK Python do Docker** (`pip install docker`) — o Airflow (que já é Python) fala diretamente com o socket do Docker via API HTTP, sem precisar do binário `docker` instalado. Mais simples de configurar.

**Recomendo a opção 2.** Pra isso:
- Monte o socket do Docker do host dentro dos containers do Airflow: `/var/run/docker.sock:/var/run/docker.sock`.
- Instale a lib `docker` no Airflow — a imagem oficial aceita uma variável `_PIP_ADDITIONAL_REQUIREMENTS: docker` pra instalar pacotes extras na inicialização (mesmo princípio do `opensky-poller`, que instala dependências no start).
- Escreva uma função auxiliar (`airflow/plugins/spark_submit_helpers.py`) que usa `docker.from_env().containers.get("spark").exec_run(...)` pra rodar um script Python **dentro** do container `spark` já configurado, capture a saída, e levante uma exceção se o código de saída não for zero — isso é importante, porque uma `PythonOperator` do Airflow só marca a tarefa como falha se uma exceção Python for levantada; só rodar o comando sem checar o resultado faria o Airflow achar que tudo deu certo mesmo se o script Spark quebrou.

**Consideração de segurança que vale documentar (não resolver agora):** montar o socket do Docker dentro de um container dá a ele, na prática, controle total sobre o Docker do host — equivalente a acesso root. Pra um projeto local de portfólio, é uma simplificação aceitável (documente isso explicitamente no README), mas seria inaceitável num ambiente de produção real.

## As 3 DAGs

### `airflow/dags/reference_data_dag.py`

Schedule diário (`schedule_interval="@daily"` ou um cron explícito). Duas tasks encadeadas: dispara `bronze_reference_load.py`, depois (com dependência, `>>` na sintaxe do Airflow) `silver_reference_load.py`. Baixo risco, já testamos essa lógica manualmente na Fase 2 — aqui só estamos automatizando o agendamento.

### `airflow/dags/silver_gold_pipeline_dag.py`

Schedule mais frequente (ex: a cada 15-30 minutos, já que o streaming está sempre trazendo dados novos). Encadeia: `silver_flights_clean.py` → `silver_flight_events.py` → `gold_aggregates.py` → `maintenance.py` (esse último não precisa rodar toda vez — considere um schedule mais espaçado só pra ele, ou uma branch condicional no DAG, sua escolha).

### `airflow/dags/streaming_health_sensor_dag.py`

Esse é conceitualmente diferente dos outros dois — não dispara um job Spark, **monitora** o que já está rodando sozinho (o `opensky-poller` e o `bronze_flights_stream.py`, que vivem fora do controle do Airflow). Schedule curto (ex: a cada 5-10 min). A task:
1. Consulta a contagem atual de `bronze.flight_positions` (via `spark_submit_helpers`, chamando um pequeno script que imprime a contagem).
2. Compara com a contagem da execução anterior — guardada usando **Airflow Variables** (`Variable.get`/`Variable.set`, um jeito simples do Airflow persistir um valor pequeno entre execuções de DAG, sem precisar de uma tabela própria).
3. Se a contagem não aumentou desde a última checagem, levanta uma exceção — isso marca a tarefa como falha, e o Airflow mostra isso visualmente na UI (e pode disparar alertas por e-mail/Slack se você configurar isso depois).

**Por que isso importa:** sem esse sensor, se o poller ou o job de streaming morrerem silenciosamente (como quase aconteceu quando eu matei processos sem querer, lembra?), você só descobriria olhando manualmente. Esse DAG torna isso visível automaticamente.

## Critério de verificação

1. `docker compose up -d postgres airflow-init` roda uma vez sem erro, depois `docker compose up -d airflow-webserver airflow-scheduler` — acesse `http://localhost:8081` e veja a UI do Airflow.
2. As 3 DAGs aparecem na UI com o grafo de dependências correto (você consegue ver visualmente que `silver_flights_clean` roda antes de `silver_flight_events`, por exemplo).
3. Dispare o `silver_gold_pipeline_dag` manualmente pela UI (botão "Trigger DAG") e confirme que completa com sucesso — mesma verificação que fizemos rodando na mão, só que agora orquestrada.
4. Pare o `opensky-poller` de propósito (`docker compose stop opensky-poller`) e confirme que o `streaming_health_sensor_dag` detecta e falha na próxima execução — depois lembre de religar o poller.

## Quando travar

- Erros de permissão em `dags/`/`logs/` quase sempre são o `AIRFLOW_UID` não configurado antes do primeiro `docker compose up` — já vimos esse padrão de bug antes neste projeto.
- Se `exec_run` retornar sucesso mas o script Spark na verdade falhou, confira se você está checando o `exit_code` retornado — por padrão, algumas chamadas da SDK do Docker não levantam exceção sozinhas, você precisa checar explicitamente.
- Se o Airflow não enxergar o container `spark` pelo nome, confirme que os containers do Airflow estão na mesma rede Docker (`aviation-lakehouse`) que o resto do projeto.

## Sources

- [Apache/Airflow and PostgreSQL with Docker and Docker Compose | Towards Data Science](https://towardsdatascience.com/apache-airflow-and-postgresql-with-docker-and-docker-compose-5651766dfa96/)
