# Fase 1 — Iceberg + MinIO + Nessie funcionando ponta a ponta

## Objetivo

Provar que o Spark consegue criar, escrever e ler uma tabela **Iceberg**, usando o **Nessie** como catálogo e o **MinIO** como storage — tudo rodando nos containers da Fase 0. O critério de sucesso: uma tabela de teste criada via Spark aparece como arquivos reais (Parquet + metadata JSON) dentro do bucket `warehouse` do MinIO, e pode ser lida de volta tanto pelo Spark quanto por uma ferramenta independente (DuckDB), confirmando que não é só "Spark lembrando de algo em memória".

## Por que esta fase é a mais arriscada do projeto inteiro

Isso não é exagero do guia anterior — é o ponto onde a maioria dos tutoriais de Iceberg na internet quebra silenciosamente. O motivo: Spark, Iceberg e Nessie não são uma coisa só, são bibliotecas Java (JARs) separadas que precisam ter versões **compatíveis entre si**. Se você pegar a versão errada de qualquer uma, o erro que aparece geralmente é críptico (`NoSuchMethodError`, `ClassNotFoundException`) e não fala nada sobre "versão incompatível" — ele só reclama de algo interno que sumiu ou mudou de assinatura entre versões.

Trate a escolha de versões como parte do trabalho, não como um detalhe — reserve tempo pra isso antes de escrever qualquer lógica de negócio.

## As 4 peças que precisam se encaixar

1. **Versão do Spark** (e a versão do Scala que ele foi compilado, ex: Spark 3.5 com Scala 2.12) — isso define o "sufixo" dos pacotes que você vai baixar.
2. **`iceberg-spark-runtime`** — o pacote que ensina o Spark a entender o formato de tabela Iceberg. Precisa bater com a dupla (versão do Spark + versão do Scala) exata.
3. **`nessie-spark-extensions`** — o pacote que ensina o Spark a falar com o catálogo Nessie (incluindo a sintaxe SQL de branches, que vamos usar na Fase 7). Também precisa bater com a versão do Spark.
4. **`iceberg-aws`** (ou especificamente o módulo que traz o `S3FileIO`) — separado do runtime principal do Iceberg, é o que permite ao Iceberg gravar arquivos num storage S3-compatible (no nosso caso, MinIO).

**Como descobrir a combinação certa:** procure a documentação oficial do Iceberg (seção "Spark" / "Getting Started") e da documentação do Nessie (seção de integração com Spark) — ambas geralmente mostram, pra cada versão do Iceberg, quais versões de Spark são suportadas. Escolha uma versão "estável há um tempo" (não a mais recente lançada ontem) — reduz a chance de bugs recém-introduzidos.

**Assim que achar uma combinação que funciona, documente ela** (num `versions.env` ou até como comentário no `spark_session.py`) — você não quer redescobrir isso por tentativa e erro de novo depois.

## O que você vai construir

### `spark_jobs/common/spark_session.py`

Um único ponto no código que monta a `SparkSession` com toda a configuração de catálogo, pra você não repetir isso em todo script depois. Pense nele como "a função que todo job Spark do projeto vai chamar no início".

Conceitos que essa configuração precisa resolver (pesquise os nomes exatos das propriedades Spark/Iceberg — são bem descritivos, tipo `spark.sql.catalog.<nome>.<coisa>`):

- **Registrar um catálogo chamado `nessie`** — dizendo ao Spark "quando eu disser `nessie.algumacoisa.tabela`, procure nesse catálogo específico". Isso envolve apontar o tipo de catálogo (`SparkCatalog` do Iceberg) e a implementação real por trás (`NessieCatalog`).
- **Onde fica o Nessie** — a URL da API REST que você já validou funcionando na Fase 0 (`http://nessie:19120/api/v2` — repare que de dentro de um container Spark, você usa o hostname do serviço Docker, não `localhost`, pelo mesmo motivo que discutimos com o Kafka).
- **Qual branch usar** — Nessie tem o conceito de branch/ref (falamos disso na explicação sobre Nessie); pra esta fase, use a branch padrão.
- **Onde fica o "warehouse"** — o caminho base dentro do bucket MinIO onde as tabelas vão morar (`s3a://warehouse/`, usando o bucket que o `minio-init` já criou).
- **Qual implementação de I/O usar pra falar com o storage** — a peça do `iceberg-aws` que sabe conversar com S3/MinIO.
- **Como chegar no MinIO** — como o MinIO não é o AWS S3 de verdade, o Spark precisa saber o endpoint customizado (`http://minio:9000`), as credenciais (usuário/senha do `.env`), e que deve usar "path-style access" (uma particularidade de como MinIO estrutura URLs de bucket, diferente do S3 real — pesquise esse termo se a leitura/escrita falhar com erro de URL malformada).

### Rodando o Spark — via container no docker-compose

Você decidiu ir direto pelo caminho "de produção": um serviço `spark` no `docker-compose.yml`, na mesma rede dos containers da Fase 0. Isso adianta trabalho que você faria de qualquer forma nas Fases 3-5 (Structured Streaming, jobs batch, Airflow disparando `spark-submit`), mas traz algumas peças novas pra pensar:

**1. Imagem**

Existem imagens Docker prontas com Spark instalado (procure por imagens oficiais/mantidas pela comunidade, ex: baseadas em `apache/spark` ou `bitnami/spark` — compare as duas, cada uma tem convenções diferentes de path e usuário). O ponto de atenção: a versão do Spark dentro da imagem precisa ser a mesma que você escolheu na etapa de alinhamento de versões acima — não adianta pesquisar a combinação certa de JARs e depois pegar uma imagem com uma versão de Spark diferente.

**2. Volume — montar seu código dentro do container**

O container não tem acesso ao seu `spark_jobs/` por padrão — ele é um filesystem isolado. Você precisa montar (via `volumes:`) a pasta do projeto (ou pelo menos `spark_jobs/`) para dentro do container, num path tipo `/opt/spark_jobs` ou similar. Assim, quando você editar um arquivo Python no seu editor no WSL, o container já enxerga a mudança na próxima execução — sem precisar rebuildar imagem toda hora.

**3. Rede — reaproveitar o que você já validou na Fase 0**

Como o `spark` vai estar no mesmo arquivo `docker-compose.yml` (ou pelo menos na mesma rede Docker) que `minio`, `nessie` e `kafka`, ele já enxerga os outros serviços pelos hostnames que você já usa (`minio:9000`, `nessie:19120`, `kafka:9092`) — nenhuma configuração de rede nova é necessária além do que você já tem.

**4. Como rodar um comando/script dentro do container**

Diferente do PySpark local (onde você roda `python meu_script.py` direto), com Spark containerizado você normalmente usa `docker exec` para entrar no container e rodar `spark-submit` ou `pyspark` (modo interativo) de dentro dele, ou configura o serviço pra já rodar um comando específico. Pra essa fase de teste exploratório, o modo interativo (`docker exec -it spark pyspark ...`) é mais prático — você digita os 3 comandos SQL de teste direto no shell interativo do Spark e vê o resultado na hora, sem precisar escrever um script `.py` ainda.

**5. Pacotes (JARs)**

Mesmo containerizado, o princípio não muda: os pacotes (`iceberg-spark-runtime`, `nessie-spark-extensions`, `iceberg-aws`) são declarados via `--packages` (coordenadas Maven, formato `grupo:artefato:versão`) na hora de iniciar o `pyspark`/`spark-submit` — baixados na primeira execução. Você pode passar isso como parte do comando do `docker exec`, ou como uma variável de ambiente do serviço (pesquise se a imagem que você escolheu tem uma convenção própria, tipo `SPARK_EXTRA_PACKAGES` ou similar).

**Armadilha nova (que não existia no caminho local):** a primeira execução vai baixar os JARs da internet — se seu container não tiver rota de rede pra fora (raro, mas confirme se sua config de Docker/WSL bloqueia algo), ou se você rodar o container sem persistir o cache de pacotes baixados (um volume pra pasta `.ivy2`/`.m2` do Spark), você vai re-baixar tudo a cada `docker compose down && up`. Vale considerar um volume nomeado pra esse cache desde já.

### Tabela de teste

Depois que a sessão conectar, o teste é simples:
1. `CREATE TABLE nessie.demo.hello (id INT, nome STRING) USING iceberg`
2. `INSERT INTO nessie.demo.hello VALUES (1, 'teste')`
3. `SELECT * FROM nessie.demo.hello`

Se os 3 passarem sem erro, a canalização inteira (Spark → Nessie → MinIO) está funcionando.

## Critério de verificação (não avance pra Fase 2 sem isso)

1. Os 3 comandos SQL acima rodam sem erro no Spark.
2. No console do MinIO (ou via `mc ls`), navegue até o bucket `warehouse` e confirme que apareceram arquivos — uma pasta `metadata/` (com arquivos `.json` e `.avro`) e uma pasta `data/` (com um arquivo `.parquet`) para a tabela `demo/hello`. Isso prova que os dados são arquivos reais, não só um estado em memória do Spark.
3. Abra o DuckDB (`duckdb -ui`, do jeito que combinamos), instale a extensão Iceberg (`INSTALL iceberg; LOAD iceberg;`), e tente ler a mesma tabela — via PyIceberg ou apontando pro caminho do metadata diretamente. Isso confirma que a tabela é interoperável entre motores diferentes, não uma dependência escondida do Spark.

## Quando travar

- Erros como `NoSuchMethodError` ou `ClassNotFoundException` quase sempre são incompatibilidade de versão entre Spark/Iceberg/Nessie — antes de me perguntar, confirme que as 3 versões realmente pertencem à mesma "geração" segundo a documentação oficial.
- Erros de conexão recusada com o MinIO geralmente são o endpoint errado (lembrar: dentro do container `spark`, sempre use o hostname `minio`, nunca `localhost` — `localhost` de dentro de um container se refere ao próprio container) ou esquecer o "path-style access".
- Se o container `spark` não conseguir alcançar `minio`, `nessie` ou `kafka` pelo hostname, confirme que o serviço `spark` está declarado no mesmo `docker-compose.yml` (ou explicitamente na mesma rede) que os outros — sem isso, o Docker não resolve os hostnames entre eles.
- Traga o erro completo (stack trace, não só a última linha) quando voltar — nesses casos de incompatibilidade de versão, a causa raiz geralmente está enterrada no meio do stack trace, não na primeira linha.
