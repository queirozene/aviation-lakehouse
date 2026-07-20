# Fase 4 — Transformações bronze → silver → gold

## Objetivo

Transformar o fluxo bruto de posições de voo (`bronze.flight_positions`) em algo analiticamente útil: eventos de decolagem/pouso, e agregações prontas pra dashboard. Diferente das fases anteriores, aqui você vai lidar com **volume de verdade** (a tabela já passou de 87 mil linhas e continua crescendo a cada 30s), então performance vira uma preocupação real, não só correção.

## Uma limpeza rápida primeiro

Reparou que o `callsign` nos dados de exemplo vem com espaço no final (`"GLO7643 "`)? Isso é assim na API da OpenSky mesmo — os campos de callsign são de tamanho fixo, preenchidos com espaço. Se você não tratar isso, qualquer `JOIN` ou comparação por callsign vai falhar silenciosamente (strings "iguais" visualmente, mas diferentes de verdade). Trate isso com `trim()` bem no início da camada silver.

## 1. `spark_jobs/batch/silver_flights_clean.py`

**Deduplicação:** múltiplas mensagens do mesmo avião podem chegar com o mesmo `event_time` (ex: se o poller e o stream reprocessarem algo). Use uma window function — particione por `(icao24, event_time)`, ordene por `ingested_at` (o mais recente vence), e mantenha só a linha com `row_number() = 1`. Pesquise `Window.partitionBy(...).orderBy(...)` e a função `row_number()` do PySpark se não tiver usado antes.

**Join com companhias:** você não tem uma coluna "airline" direta — só o `callsign`. A convenção da aviação é que os 3 primeiros caracteres do callsign são o código ICAO da companhia (ex: `GLO7643` → `GLO` → Gol). Depois do `trim()`, extraia esse prefixo (`substring` ou `left`, 3 caracteres) e junte (`LEFT JOIN`) com `silver.airlines` pela coluna `icao`. Nem todo callsign vai casar (aviação militar, privada, etc.) — está tudo bem, é um `LEFT JOIN` de propósito, não filtra fora quem não casou.

**Escrita idempotente com `MERGE INTO`:** diferente da Fase 2 (onde `createOrReplace()` bastava, porque recriávamos a tabela inteira toda vez), aqui você **não quer reprocessar tudo do zero a cada execução** — o bronze só cresce, e recalcular a silver inteira fica mais caro a cada rodada. Pesquise a sintaxe `MERGE INTO nessie.silver.flight_positions AS target USING (...) AS source ON target.icao24 = source.icao24 AND target.event_time = source.event_time WHEN NOT MATCHED THEN INSERT *` — isso insere só o que ainda não existe na silver, baseado na chave `(icao24, event_time)`. Não precisa de `WHEN MATCHED THEN UPDATE` aqui, já que uma posição de voo já registrada não muda depois.

**Simplificação aceita por agora:** o `source` do `MERGE` pode ser a tabela bronze inteira (não só as linhas novas) — o próprio `MERGE` já é inteligente o suficiente pra não duplicar nada, então funciona, só não é o mais eficiente possível conforme o volume crescer. Se algum dia isso ficar lento, o próximo passo seria filtrar o `source` por `bronze.ingested_at > <timestamp da última execução>` — guarde essa ideia pra Fase 5, quando o Airflow for orquestrar isso periodicamente e souber quando foi a última rodada.

## 2. `spark_jobs/batch/silver_flight_events.py`

**Detecção de decolagem/pouso:** use uma window function particionada por `icao24`, ordenada por `event_time`, com a função `lag()` pra "olhar" o valor de `on_ground` da linha anterior da mesma aeronave. Uma transição `on_ground: false → true` é um **pouso**; `true → false` é uma **decolagem**. Filtre só as linhas onde o valor mudou em relação à anterior (`lag(on_ground) != on_ground`).

**Achar o aeroporto mais próximo — a fórmula de haversine:** calcula distância entre dois pontos numa esfera (a Terra), dado lat/lon de cada um. A fórmula, em termos das funções trigonométricas que o Spark SQL já tem nativamente (`sin`, `cos`, `atan2`, `radians`):

```
a = sin²(Δlat/2) + cos(lat1) × cos(lat2) × sin²(Δlon/2)
distancia_km = 2 × 6371 × atan2(√a, √(1-a))
```

**Ponto de decisão importante:** escreva isso como uma expressão nativa do Spark SQL (combinando as funções acima diretamente numa coluna calculada), **não como uma UDF Python**. UDFs Python em Spark são notoriamente lentas — cada linha precisa ser serializada, enviada pro processo Python, processada, e volta — porque quebra a otimização do Catalyst (o otimizador de queries do Spark). Funções nativas do Spark SQL rodam direto na JVM, sem esse custo. Pesquise as funções `radians`, `sin`, `cos`, `atan2`, `sqrt` no módulo `pyspark.sql.functions`.

**Como achar o "mais próximo":** você precisa comparar cada evento de decolagem/pouso contra **todos** os aeroportos da `silver.airports` e pegar o de menor distância. Isso é, na prática, um `CROSS JOIN` entre eventos e aeroportos, seguido de uma window function (`row_number()` particionado por evento, ordenado pela distância calculada) pra pegar só o mais próximo de cada um. Com ~11.765 aeroportos na sua tabela silver e um número bem menor de eventos de decolagem/pouso (comparado às 87 mil posições brutas), isso é gerenciável — mas é o tipo de operação que fica cara se um dia você processar isso posição por posição em vez de só nos eventos de transição. É exatamente por isso que vale a pena ter passado primeiro pelos eventos de decolagem/pouso, e não fazer essa conta pra cada uma das 87 mil linhas.

**Saída:** `nessie.silver.flight_events` com algo como `(icao24, event_type, event_time, nearest_airport_icao, distance_km)`.

## 3. `spark_jobs/batch/gold_aggregates.py`

**Um problema conceitual pra resolver antes de codar:** você não tem dados de "rota programada" (origem/destino planejados) — só o que o ADS-B te dá, que é posição. Como então calcular "voos por rota"? A resposta está na tabela `silver.flight_events` que você acabou de criar: para cada aeronave (`icao24`), pareie uma **decolagem** com a **próxima aterrissagem** subsequente no tempo (mesma window function, `lead()` dessa vez, particionado por `icao24`, ordenado por `event_time`). Isso te dá pares `(aeroporto_origem, aeroporto_destino)` — uma "perna de voo" inferida, não programada, mas real.

Com isso montado, as agregações ficam diretas:
- **`gold.flights_per_route_daily`**: agrupe as pernas de voo inferidas por `(aeroporto_origem, aeroporto_destino, data)`, conte.
- **`gold.airline_speed_altitude_daily`**: agrupe `silver.flight_positions` (já com a companhia junto, da etapa anterior) por `(airline, data)`, calcule `avg(velocity)`, `avg(baro_altitude)`.
- **`gold.airport_congestion_hourly`**: em vez de tentar associar cada uma das 87 mil posições brutas a um aeroporto (caro), use `silver.flight_events` — conte aeronaves distintas com decolagem ou pouso em cada `(aeroporto, hora)`. É uma proxy razoável de "movimento" sem o custo de reprocessar tudo.
- **`gold.delay_estimates`**: aqui, seja honesto na documentação — você não tem horário programado de voo, então não existe "atraso" no sentido tradicional. O que dá pra calcular é uma **heurística de tempo de solo** (turnaround): tempo entre um pouso e a próxima decolagem da mesma aeronave num mesmo aeroporto, comparado à mediana desse tempo pro aeroporto. Documente isso claramente como aproximação — é honestidade técnica que conta a seu favor numa entrevista, não contra.

## 4. Manutenção: compactação e expiração de snapshots

Confirmei a sintaxe exata na documentação oficial do Iceberg antes de escrever isso (são "stored procedures" do Iceberg, chamados via `CALL`):

```sql
CALL nessie.system.rewrite_data_files(table => 'bronze.flight_positions')
```
Isso combina os muitos arquivos Parquet pequenos que o streaming da Fase 3 vem gerando a cada 30s (lembra do aviso do guia da Fase 3?) em arquivos maiores — reduz overhead de metadata e acelera leituras futuras.

```sql
CALL nessie.system.expire_snapshots(
    table => 'bronze.flight_positions',
    older_than => TIMESTAMP '2026-07-01 00:00:00.000',
    retain_last => 10
)
```
Remove snapshots antigos (e os arquivos que só pertenciam a eles) — sem isso, o histórico de versões cresce pra sempre e ocupa espaço. `retain_last` garante que pelo menos os N mais recentes nunca são removidos, não importa a data.

**Rode isso manualmente por agora** (fora do fluxo principal) — vai virar um job agendado quando o Airflow entrar na Fase 5.

## Critério de verificação

1. `silver.flight_positions` tem uma linha por `(icao24, event_time)` único — rodar o `MERGE` duas vezes seguidas não deveria mudar a contagem de linhas na segunda vez.
2. `silver.flight_events` tem eventos de decolagem/pouso com `nearest_airport_icao` fazendo sentido geograficamente (pega um evento, confere a distância calculada — deveria ser um número pequeno, poucos km, não centenas).
3. As tabelas gold têm números plausíveis — ex: aeroportos grandes (GRU, SBSP, SBBR) aparecendo com mais movimento em `airport_congestion_hourly` do que aeroportos pequenos.
4. Rodar `rewrite_data_files` reduz visivelmente o número de arquivos Parquet da tabela bronze no MinIO (compare a contagem de arquivos antes/depois via `mc ls`).

## Quando travar

- Se o `MERGE INTO` reclamar de múltiplas linhas casando a mesma chave no `target`, é sinal de que a deduplicação anterior não pegou tudo — revise a window function.
- Se a distância do haversine der números absurdos (milhares de km pro "aeroporto mais próximo"), confira se você não trocou `latitude`/`longitude` de posição em algum lugar da fórmula — esse é o erro mais comum nesse tipo de cálculo.
- Se `rewrite_data_files` demorar muito ou consumir memória demais, é porque o volume de arquivos pequenos já acumulou bastante — normal na primeira execução, vai ficando mais rápido depois que virar rotina.
