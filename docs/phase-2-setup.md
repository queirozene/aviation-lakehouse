# Fase 2 — Ingestão batch de dados de referência (aeroportos e companhias)

## Objetivo

Popular o lakehouse com os dados "estáticos" que o resto do projeto vai precisar como referência: informações de aeroportos e companhias aéreas. Diferente da Fase 3 (streaming, dados mudando o tempo todo), aqui é um job batch simples — baixa um CSV, grava como tabela Iceberg, sem complexidade de tempo real. É a fase de menor risco técnico do projeto, depois de toda a dor da Fase 1 — mas ainda tem decisões de modelagem que valem reflexão.

## Fonte de dados: dois datasets diferentes (correção)

Fiz uma pesquisa e confirmei um erro no guia original: o **OurAirports não publica dados de companhias aéreas** — só aeroportos e datasets relacionados (frequências de rádio, pistas, países, navaids). Pra companhias, precisamos de uma segunda fonte.

**Aeroportos — OurAirports** ([ourairports.com/data](https://ourairports.com/data/), espelhado no GitHub em `davidmegginson/ourairports-data`):
- **`airports.csv`** — todo aeroporto do mundo (incluindo pequenas pistas privadas), com colunas como `ident` (código ICAO), `iata_code`, `name`, `type` (ex: `large_airport`, `heliport`), `iso_country`, `latitude_deg`, `longitude_deg`. **Tem cabeçalho** na primeira linha.

**Companhias aéreas — OpenFlights** (`github.com/jpatokal/openflights`, arquivo `data/airlines.dat`):
- URL direta pra download: `https://raw.githubusercontent.com/jpatokal/openflights/master/data/airlines.dat`
- **Atenção, formato diferente do que você esperaria:** apesar da extensão `.dat`, é um CSV comum por dentro — mas **sem linha de cabeçalho**. As colunas, na ordem em que aparecem, são: `airline_id, name, alias, iata, icao, callsign, country, active`. Você vai precisar nomear essas colunas manualmente ao ler o arquivo (o Spark não tem como adivinhar os nomes sem cabeçalho).
- Valores nulos aparecem como a string literal `\N` (dois caracteres, barra invertida + N) em vez de célula vazia — trate isso explicitamente ao ler, senão sua coluna fica com um monte de strings `"\N"` em vez de nulos de verdade.

Baixe os dois manualmente primeiro e dê uma olhada crua no conteúdo antes de escrever qualquer código — confirmar que o `airlines.dat` realmente não tem cabeçalho, por exemplo, evita um bug bobo de tratar a primeira linha de dados como se fosse nome de coluna.

## O que você vai construir

### 1. `ingestion/reference_data/download_ourairports.py` e `download_openflights.py` (ou um único script pros dois)

Scripts simples: fazem o download do `airports.csv` (OurAirports) e do `airlines.dat` (OpenFlights) e salvam localmente numa pasta de staging (ex: `data/raw/` — crie um `.gitignore` pra essa pasta, dados baixados não devem ir pro Git). Nada sofisticado aqui — é só um `requests.get()` (ou `urllib`) salvando o conteúdo em disco. Pode ser um script único que baixa os dois, ou dois arquivos separados — sua escolha, já que são fontes/formatos independentes.

**Pergunta pra você decidir:** esse script roda fora do container Spark (no seu WSL, com Python simples) ou dentro dele? Como não depende de nenhuma lib do Spark, faz mais sentido rodar fora — só precisa que o arquivo baixado fique em algum lugar que o container Spark também enxergue (lembra do volume `./spark_jobs:/opt/spark_jobs`? Pode fazer sentido ter uma pasta `data/` na raiz do projeto, montada como volume adicional no serviço `spark`, ou simplesmente baixar direto para dentro de `spark_jobs/` mesmo).

### 2. `spark_jobs/batch/bronze_reference_load.py`

Aqui você usa o `get_spark_session()` que já construímos. A ideia da camada **bronze**: os dados entram "quase crus" — o mínimo de tratamento possível, só o suficiente pra existir como tabela.

Passos conceituais:
1. Ler os arquivos com o leitor do Spark (`spark.read.csv(...)`). **Atenção às diferenças entre as duas fontes:** `airports.csv` usa `header=True` (tem cabeçalho); `airlines.dat` usa `header=False` e você precisa passar os nomes de coluna manualmente (`toDF("airline_id", "name", "alias", "iata", "icao", "callsign", "country", "active")` ou schema explícito). No `airlines.dat`, considere também tratar a string `\N` como nulo (existe uma opção `nullValue` no leitor CSV do Spark pra isso). Deixe o Spark inferir o schema automaticamente por enquanto (`inferSchema=True`) — não se preocupe em tipar direito ainda, isso é trabalho da camada silver.
2. Adicionar uma coluna de timestamp de ingestão (ex: `ingested_at`, com a hora atual) — boa prática pra rastrear quando aquele dado entrou no lake, útil pra debug depois.
3. Escrever como tabela Iceberg: `nessie.bronze.airports_raw` e `nessie.bronze.airlines_raw`. Repare no padrão do nome do catálogo: `nessie.<namespace>.<tabela>` — mesma estrutura que você já usou na Fase 1 com `nessie.demo.hello`, só que agora o namespace é `bronze` em vez de `demo`.

**Lembrete da Fase 1:** o namespace `bronze` precisa ser criado explicitamente antes (`CREATE NAMESPACE nessie.bronze`) — você já bateu nesse erro uma vez, agora sabe reconhecer.

**Como escrever a tabela:** pesquise a diferença entre `df.write.saveAsTable(...)` e `df.writeTo(...).create()` (ou `.createOrReplace()`) no contexto do Iceberg — a sintaxe "DataFrame V2" (`writeTo`) é a recomendada pelo Iceberg pra ter controle fino sobre criação/particionamento. Para esta fase, sem necessidade de particionamento ainda (os volumes são pequenos), a escolha entre as duas é mais estilística — mas vale entender a diferença agora, porque no streaming (Fase 3) e nos MERGEs (Fase 4) você vai precisar da API mais específica do Iceberg.

### 3. Camada silver — `spark_jobs/batch/` (nome de arquivo à sua escolha, ex: `silver_reference_load.py`)

Aqui entra tratamento de verdade:
- **Filtrar** só o que interessa pro projeto: aeroportos com `iso_country` no seu escopo (Brasil — `BR` — e talvez os vizinhos da América do Sul, dependendo de quanto você quer capturar depois no streaming). Isso reduz drasticamente o volume de linhas.
- **Atenção a uma inconsistência entre as duas fontes:** `airports.csv` usa códigos ISO de país (`BR`, `AR`, `US`...) na coluna `iso_country`; já o `airlines.dat` do OpenFlights usa o **nome completo do país por extenso** (`"Brazil"`, não `"BR"`) na coluna `country`. Se você for filtrar/juntar essas duas tabelas por país em algum momento, vai precisar normalizar isso — decida se padroniza pra código ISO ou pra nome por extenso, e documente a escolha.
- **Tipar corretamente**: `latitude_deg`/`longitude_deg` como `DOUBLE`, não string; talvez descartar linhas com coordenadas nulas (aeroportos "fechados" ou sem dados completos).
- **Renomear/selecionar colunas** pra um schema mais limpo e estável — a tabela silver é o que o resto do projeto (silver de voos, gold) vai consumir, então vale a pena ela ter nomes de coluna consistentes com o resto do seu modelo de dados (pense em como você vai nomear campos parecidos na tabela de voos depois).
- Escrever como `nessie.silver.airports` e `nessie.silver.airlines`.

**Pergunta de modelagem pra você pensar:** faz sentido ter uma tabela `silver.airports` só com aeroportos ativos (`type != 'closed'`), ou você quer manter tudo e deixar o filtro pra quem consome depois? Não existe resposta errada aqui — é uma decisão de design, documenta o motivo da escolha que fizer (um comentário curto no código ou uma linha no README já basta).

## Critério de verificação

1. As tabelas bronze existem e têm a mesma contagem de linhas que os arquivos originais — compare `wc -l` no arquivo baixado vs. `SELECT COUNT(*) FROM nessie.bronze.airports_raw` (e o mesmo pra `airlines_raw`). **Atenção:** `airports.csv` tem cabeçalho, então `wc -l` vai dar uma linha a mais que a contagem real de registros; `airlines.dat` não tem cabeçalho, então ali o número deve bater exatamente.
2. `SELECT * FROM nessie.silver.airports WHERE iso_country = 'BR'` retorna aeroportos que você reconhece — Guarulhos (`SBGR`), Congonhas (`SBSP`), Brasília (`SBBR`). Se os códigos ICAO não baterem com o que você espera, é sinal de que o filtro ou o schema saiu errado.
3. Volte no MinIO (ou via `mc ls`) e confirme que apareceram os prefixos `bronze/` e `silver/` dentro do bucket `warehouse`, com arquivos Parquet reais — mesmo princípio de verificação da Fase 1.

## Quando travar

- Se o `CREATE NAMESPACE` para `bronze`/`silver` der conflito ou erro estranho, lembre que namespaces no Nessie fazem parte do "estado versionado" do catálogo — tudo bem se você já tiver criado sem querer durante testes, só confirme que não ficou duplicado.
- Erros de tipo (`cannot resolve column X`, valores nulos inesperados) geralmente vêm de assumir que o CSV está mais "limpo" do que está — dê uma olhada direta nas primeiras linhas do CSV cru antes de desconfiar do seu código Spark.
- Traga o erro completo, como sempre — mas essa fase deve ser bem mais tranquila que a Fase 1.
