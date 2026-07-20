# Fase 3 — Streaming: OpenSky → Kafka → Iceberg bronze

## Objetivo

Ter um fluxo contínuo de posições de voos reais entrando no lakehouse: um processo Python consulta a API da OpenSky Network periodicamente, publica os eventos no Kafka, e um job Spark Structured Streaming lê do Kafka e grava em `nessie.bronze.flight_positions`. É a parte mais "viva" do projeto — depois dela rodando, os dados vão se acumulando sozinhos enquanto você constrói o resto.

## Descoberta importante: os limites da API mudam o design (leia antes de codar)

Pesquisei a documentação oficial da OpenSky antes de escrever este guia, porque o plano original assumia "poll a cada 10-15 segundos" — e isso está **incorreto** pra cobrir uma área do tamanho do Brasil ou da América do Sul. Vale entender o porquê, porque isso muda uma decisão de design importante.

**Como funciona o sistema de créditos:** cada chamada ao endpoint `/states/all` custa "créditos", calculados pela área do bounding box (`lamin`/`lomin`/`lamax`/`lomax`) que você consulta, em graus quadrados:
- até 25 graus² → 1 crédito
- 25–100 graus² → 2 créditos
- 100–400 graus² → 3 créditos
- acima de 400 graus² (ou consulta global) → 4 créditos

**O problema:** um bounding box cobrindo o Brasil inteiro (ou a América do Sul) tem uma área muito acima de 400 graus² — ou seja, **cada chamada já custa o máximo, 4 créditos**, não importa a forma exata do retângulo.

**Os limites diários de créditos:**
- Usuário anônimo (sem conta): 400 créditos/dia → **100 chamadas/dia** → 1 chamada a cada ~14 minutos
- Usuário registrado (conta gratuita, sem receptor ADS-B próprio): 4.000 créditos/dia → 1.000 chamadas/dia → 1 chamada a cada ~1,5 minuto
- Usuário "contribuidor ativo" (tem um receptor ADS-B próprio rodando 30%+ do tempo): 8.000 créditos/dia → 1 chamada a cada ~43 segundos

Ou seja: **nenhum desses tiers permite poll a cada 10-15 segundos indefinidamente** se você quiser cobrir o Brasil/América do Sul inteiros. Isso não é um erro de configuração seu — é um limite real da API gratuita.

## Decisão de design (definida)

Depois de pesar as opções, a escolha pra este projeto é:

- **Área**: América do Sul inteira (bounding box amplo, mantendo o escopo geográfico original do projeto)
- **Intervalo de poll**: **15 segundos**
- **Conta**: **precisa ser registrada** (OAuth2) — com conta anônima (400 créditos/dia), 15s de intervalo esgotaria o orçamento em só ~25 minutos por dia, o que é curto demais mesmo com a estratégia de "janela ao vivo" abaixo. Com conta registrada (4.000 créditos/dia), a matemática é: 4.000 ÷ 4 créditos/chamada = 1.000 chamadas ÷ (chamada a cada 15s) ≈ **4h10min de streaming ativo por dia**, antes de esgotar o orçamento diário.
- **Comportamento ao esgotar o orçamento**: em vez de deixar a API rejeitar com `429` e o poller ficar tentando às cegas, o poller **rastreia seu próprio consumo de créditos** (um contador que soma 4 a cada chamada bem-sucedida, resetado a cada novo dia) e **para proativamente antes de estourar**, emitindo um aviso claro tipo `"Orçamento diário de créditos da OpenSky esgotado — pausando até o reset"`. Isso é mais robusto que só reagir a erros — você sabe exatamente quando vai parar, em vez de descobrir por tentativa e erro.

**Por que 15s e não mais rápido/mais devagar:** um intervalo mais agressivo (ex: 2s) esgotaria o orçamento em ~33 minutos — ótimo pra um vídeo de demo gravado na hora, péssimo se alguém abrir o projeto num horário aleatório do dia e encontrar tudo parado há horas. 15s dá uma janela de ~4h de streaming genuinamente ativo (dado "vivo" o suficiente pra qualquer demo de poucos minutos) sem sacrificar tanto tempo de disponibilidade. Documente essa escolha no README do projeto — é um trade-off real, vale explicar o raciocínio pra quem for avaliar o projeto.

**Autenticação (OAuth2, obrigatória pra essa decisão):** a OpenSky migrou pra OAuth2 (client credentials) — não aceita mais usuário/senha direto. Você troca um `client_id`/`client_secret` (gerados no site deles, após criar uma conta gratuita) por um token de acesso, num endpoint separado de autenticação, e passa esse token como `Authorization: Bearer <token>` nas chamadas — o token expira em 30 minutos, então o poller precisa renovar automaticamente (guarde o horário de expiração retornado, não tente adivinhar quando renovar).

## O que você vai construir

### 1. `ingestion/opensky/poller.py`

Um loop que roda a cada 15 segundos e:
- Monta a URL de consulta ao `/states/all`, com os parâmetros `lamin`, `lomin`, `lamax`, `lomax` cobrindo o bounding box da América do Sul.
- Trata a resposta: o campo `states` do JSON é uma **lista de listas** (não uma lista de objetos/dicionários) — cada posição do array interno tem um significado fixo por índice (não por nome de chave). Os principais, na ordem: índice 0 = `icao24`, 1 = `callsign`, 2 = `origin_country`, 3 = `time_position`, 4 = `last_contact`, 5 = `longitude`, 6 = `latitude`, 7 = `baro_altitude`, 8 = `on_ground`, 9 = `velocity`, 10 = `true_track`, 11 = `vertical_rate`. Você vai precisar mapear esses índices pra um dicionário com nomes de campo legíveis antes de publicar no Kafka.
- **Autenticação OAuth2**: uma função separada que troca `client_id`/`client_secret` por um token de acesso, chamada novamente sempre que o token expirar (guarde o horário de expiração retornado na resposta, não tente adivinhar — 30 minutos é o valor atual, mas não hardcode esse número, use o que a API te disser).

**Controle de orçamento de créditos — parte central deste script, não um extra:**
- Mantenha um contador em memória de créditos consumidos no dia corrente (cada chamada bem-sucedida ao `/states/all` com esse bounding box soma 4). Reset esse contador quando a data mudar (compare o dia atual com o dia da última chamada).
- **Antes** de cada chamada, verifique se `créditos_usados + 4 > 4000`. Se sim, **não faça a chamada** — em vez disso, logue um aviso claro (ex: `"[WARN] Orçamento diário de créditos da OpenSky esgotado (4000/4000). Pausando poller até o próximo reset."`) e espere (dorme em intervalos maiores, tipo a cada alguns minutos, checando se o dia virou) até o contador resetar.
- Trate `HTTP 429` como uma **camada de segurança adicional**, não a estratégia principal — mesmo com o controle proativo, pode haver imprecisão (relógio, chamadas concorrentes, etc.). Se vier um 429 mesmo assim, a resposta traz um header `X-Rate-Limit-Retry-After-Seconds` dizendo exatamente quanto esperar — leia esse header em vez de usar um valor fixo/arbitrário no seu código.
- Logue de forma visível quando o poller retomar depois de uma pausa por orçamento esgotado — isso ajuda a diagnosticar rapidamente, se alguém olhar os logs, se o pipeline está "vivo mas em pausa programada" versus genuinamente quebrado.

### 2. `ingestion/opensky/producer.py`

Publica cada posição de voo (já convertida do índice numérico pra um dicionário) como uma mensagem JSON no tópico Kafka `flights.raw`, usando o `icao24` (identificador único da aeronave) como **key** da mensagem — isso importa pra Fase 4, quando você for deduplicar/ordenar eventos por aeronave, já que mensagens com a mesma key no Kafka são garantidas de ficar na mesma partição, preservando ordem relativa.

Pesquise a biblioteca `kafka-python` ou `confluent-kafka` pra Python (qualquer uma serve) — a configuração de conexão usa o endereço do Kafka que você já validou na Fase 0 (`kafka:9092`, o listener `INTERNAL`, já que esse script vai rodar dentro de algum container ou processo que precisa alcançar o Kafka pela rede Docker — decida se ele roda como serviço próprio no `docker-compose.yml` ou junto do container Spark).

**Pergunta de design:** esse poller/producer roda como um serviço **novo** no `docker-compose.yml` (um container Python dedicado, rodando continuamente) ou dentro do container `spark` que você já tem? Rodar como serviço dedicado é mais "correto" arquiteturalmente (o poller não depende de Spark pra existir), mas dá mais um serviço pra gerenciar. Sua escolha — documente o porquê.

### 3. `spark_jobs/streaming/bronze_flights_stream.py`

Diferente dos jobs batch da Fase 2, este usa **Structured Streaming** — a API do Spark pra processamento contínuo. Conceitos novos:

- **Leitura como stream**: em vez de `spark.read.csv(...)`, você usa `spark.readStream.format("kafka")...load()`, apontando pro `kafka:9092` e o tópico `flights.raw`. O resultado é um DataFrame "sem fim" — o Spark trata como se os dados continuassem chegando indefinidamente.
- **Parsing do JSON**: as mensagens do Kafka chegam como bytes numa coluna `value` — você precisa fazer o parse explícito do JSON pra colunas reais, usando um schema definido manualmente (`from_json`, com um `StructType` que você declara — o Spark não consegue inferir schema de um stream, diferente do batch).
- **Escrita como stream em Iceberg**: `df.writeStream.format("iceberg")...`, apontando pra `nessie.bronze.flight_positions`. Precisa de duas configs novas: um **checkpoint location** (um caminho, dentro ou fora do MinIO, onde o Spark guarda o progresso — o que já foi processado, pra não duplicar nem perder dados se o job reiniciar) e um **trigger** (de quanto em quanto tempo o Spark "commita" um novo micro-lote de dados pro Iceberg — algo como 30 segundos é um bom ponto de partida, nem tão frequente que gere excesso de arquivos pequenos, nem tão espaçado que pareça "não ao vivo").

**Ponto crítico pra lembrar (já sinalizado no plano):** cada commit do streaming gera novos arquivos pequenos no Iceberg. Com um trigger de 30s rodando por horas, isso acumula rápido — é a razão de existir um job de compactação (`rewrite_data_files`) na Fase 4. Não precisa resolver isso agora, só ter consciência de que a tabela vai "sujar" com muitos arquivos pequenos até você rodar a compactação.

## Critério de verificação

1. O poller roda continuamente sem crashar por pelo menos alguns minutos, chamando a cada 15s, e você vê mensagens aparecendo no tópico `flights.raw` pela Kafbat UI nesse ritmo.
2. O job de streaming do Spark está rodando (não terminou/crashou) e, consultando `nessie.bronze.flight_positions` via DuckDB ou outra sessão Spark, a contagem de linhas **aumenta** a cada verificação — prova de que o fluxo ponta a ponta está vivo, não travado em algum ponto.
3. Pegue uma linha qualquer da tabela e confira se `latitude`/`longitude` caem dentro da América do Sul — um jeito rápido de confirmar visualmente é colar as coordenadas no Google Maps.
4. **Teste o controle de orçamento sem esperar 4h de verdade**: temporariamente, diminua o valor do limite no seu código (ex: simule um teto de 40 créditos em vez de 4000) e confirme que o poller realmente para e loga o aviso de orçamento esgotado, em vez de continuar chamando ou crashar. Depois, reverta o valor pro real (4000).

## Quando travar

- `HTTP 401`/`403` da OpenSky geralmente é problema de autenticação (token expirado, client_id/secret errados, ou esqueceu de trocar pra OAuth2).
- Se o poller nunca pausa mesmo depois de muitas chamadas, revise a lógica do contador de créditos — é fácil errar o reset diário (comparar datas) ou esquecer de somar os 4 créditos em algum ponto do código.
- `HTTP 429` não deveria mais acontecer com o controle proativo funcionando direito — se acontecer, é sinal de que o contador local está dessincronizado do real (bom motivo pra revisar a lógica, não só ignorar).
- Se o job de streaming não escrever nada mesmo sem erro aparente, confira se o `checkpoint location` já existe de uma tentativa anterior falha — às vezes é preciso limpar o checkpoint pra recomeçar do zero (isso reprocessa dados, tenha isso em mente antes de apagar).
- Erros de parsing de JSON geralmente significam que o schema que você declarou não bate com o que o `producer.py` está de fato publicando — imprima uma mensagem crua do tópico (pela Kafbat UI mesmo) e compare campo a campo com o schema.

## Sources

- [OpenSky REST API — official documentation](https://openskynetwork.github.io/opensky-api/rest.html)
- [opensky-api/docs/free/rest.rst on GitHub](https://github.com/openskynetwork/opensky-api/blob/master/docs/free/rest.rst)
