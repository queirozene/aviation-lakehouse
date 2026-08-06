# Fase 6 — Consulta distribuída + Dashboard

## Objetivo

Até agora, toda consulta ao lakehouse passou pelo Spark (via `docker exec` no container, ou pelo Airflow). Esta fase adiciona uma camada de consulta **independente do Spark**: o Trino, um motor SQL distribuído feito especificamente pra esse tipo de consulta interativa rápida, e o Superset por cima, montando os dois dashboards que fecham a demonstração visual do projeto — mapa de voos ao vivo e analytics de rotas/aeroportos.

## Por que Trino, já que o Spark já funciona?

Não é redundância — é propositalmente um segundo motor lendo **o mesmo catálogo Nessie**, provando que o Iceberg cumpre a promessa de interoperabilidade entre engines. É também um ótimo argumento de portfólio: "a mesma tabela é escrita por streaming no Spark e consultada interativamente no Trino, sem cópia de dados entre os dois." Além disso, o Trino é bem mais rápido que o Spark pra consultas pontuais tipo "me mostra os últimos 100 registros" — o Spark tem overhead de inicialização de JVM que o Trino (rodando como serviço sempre ativo) não tem.

## Configuração do conector Iceberg do Trino (confirmei antes de escrever)

O Nessie expõe um endpoint **compatível com a especificação REST do Iceberg** — um caminho diferente do `/api/v1`/`/api/v2` que o Spark usa (aquele é a API nativa do Nessie; este é uma camada de compatibilidade Iceberg-REST por cima). O arquivo de propriedades do catálogo (`/etc/trino/catalog/nessie.properties` dentro do container):

```properties
connector.name=iceberg
iceberg.catalog.type=rest
iceberg.rest-catalog.uri=http://nessie:19120/iceberg
iceberg.rest-catalog.prefix=main
fs.s3.enabled=true
s3.endpoint=http://minio:9000
s3.path-style-access=true
s3.aws-access-key=minioadmin
s3.aws-secret-key=minioadmin
s3.region=us-east-1
```

Repare no `iceberg.rest-catalog.prefix=main` — é o nome da branch do Nessie (a mesma "main" que o Spark usa via `ref=main`). Nomeei o arquivo `nessie.properties` de propósito: no Trino, o **nome do arquivo** (sem a extensão) vira o nome do catálogo nas queries — então suas consultas ficam `SELECT * FROM nessie.silver.airports`, o mesmo padrão que você já usa no Spark, o que reduz confusão ao trocar de ferramenta.

## Serviço `trino` no `docker-compose.yml`

- Imagem oficial `trinodb/trino`.
- Porta `8082` (a `8080` já está com o Kafbat UI, a `8081` com o Airflow).
- Monta o arquivo de propriedades acima como volume, em `/etc/trino/catalog/nessie.properties`.
- Não precisa de inicialização especial tipo o Airflow — o Trino lê os arquivos de catálogo na subida e já fica pronto.

## Serviço `superset`

Diferente do Trino, o Superset **não vem com o driver do Trino pré-instalado** — a imagem oficial é genérica, focada no core do produto. Você vai precisar instalar o pacote Python `trino` (o dialect SQLAlchemy `sqlalchemy-trino`) na subida do container, mesmo princípio que já usamos em outros lugares do projeto (`opensky-poller` instalando dependências no start, Airflow com `_PIP_ADDITIONAL_REQUIREMENTS`). O Superset também precisa de um passo de inicialização (criar usuário admin, rodar `superset db upgrade`, `superset init`) parecido com o `airflow-init` que já construímos — considere um serviço `superset-init` que roda uma vez, separado do `superset` que fica de pé.

**String de conexão** que você vai configurar na UI do Superset (Settings → Database Connections): algo como `trino://<usuário>@trino:8082/nessie` — repare que não tem senha, já que não configuramos autenticação no Trino (aceitável pra portfólio local, documente como simplificação).

## Os dois dashboards

### 1. Mapa de voos ao vivo

A consulta por trás precisa da **posição mais recente de cada aeronave**, não o histórico inteiro — senão o mapa mostra rastros acumulados de horas, não a posição atual. Isso é uma window function (`ROW_NUMBER() OVER (PARTITION BY icao24 ORDER BY event_time DESC)`, filtrando `= 1`) — o mesmo padrão que você já usou repetidamente nos jobs Spark, agora em SQL puro no Trino.

**Decisão de performance:** rodar essa window function sobre `silver.flight_positions` inteira a cada refresh do dashboard (a cada 30-60s, se configurar auto-refresh) pode ficar pesado conforme a tabela cresce — mesmo problema que você já resolveu no `silver_flight_events.py` com watermark incremental. Aqui, uma alternativa mais simples: criar uma tabela gold pequena e materializada (`gold.current_positions`), recalculada periodicamente por um job Spark (mais um node no `silver_gold_pipeline_dag` do Airflow), e o Superset consulta essa tabela pequena em vez da tabela grande toda vez. Vale a pena pensar nisso agora, antes de configurar o auto-refresh do dashboard.

No Superset, o tipo de gráfico é **deck.gl Scatterplot** (ou "Scatter Plot" no geo), usando as colunas `latitude`/`longitude` como coordenadas.

### 2. Analytics de rotas/aeroportos

Direto das tabelas gold que você já tem prontas desde a Fase 4: `gold.flights_per_route_daily`, `gold.airline_speed_altitude_daily`, `gold.airport_congestion_hourly`. Gráficos de barra/linha simples — nenhuma novidade conceitual aqui, é a parte "fácil" depois de tudo que você já construiu.

## Critério de verificação

1. `docker exec -it trino trino --catalog nessie --execute "SHOW SCHEMAS"` retorna `bronze`, `silver`, `gold`, `demo` — prova que o Trino enxerga o mesmo catálogo que o Spark usa.
2. Uma query simples via Trino (`SELECT COUNT(*) FROM nessie.silver.flight_positions`) retorna o mesmo número que você já confirmou via Spark — prova de interoperabilidade real, não coincidência.
3. Os dois dashboards carregam no navegador sem erro, e o mapa mostra pontos dentro da América do Sul.
4. Comparação de tempo: rode a mesma query simples no Trino e no Spark (via `docker exec`) e cronometre — o Trino deve ser visivelmente mais rápido pra queries pontuais. Bom dado pra colocar no README.

## Quando travar

- Se o Trino não enxergar nenhum schema, confira o `iceberg.rest-catalog.uri` — é fácil confundir com a porta/caminho da API nativa do Nessie que usamos no Spark.
- Erros de S3 no Trino costumam ser a mesma pegadinha do `path-style-access` que já vimos no Spark — confirme que está `true`.
- Se o Superset não conseguir conectar, confirme que o driver `trino`/`sqlalchemy-trino` realmente instalou (confira o log do container na subida) antes de desconfiar da string de conexão.

## Sources

- [Nessie + Iceberg + Trino — documentação oficial do Nessie](https://projectnessie.org/iceberg/trino/)
- [Iceberg connector — Trino Documentation](https://trino.io/docs/current/connector/iceberg.html)
- [S3 Filesystem Configuration — Trino Documentation](https://trino.io/docs/current/object-storage/file-system-s3.html)
