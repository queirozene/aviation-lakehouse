# Fase 0 — Scaffolding + Docker Compose skeleton

## Objetivo

Subir a infraestrutura básica do lakehouse — storage, catálogo e streaming — sem ainda tocar em Spark ou Airflow. O critério de sucesso desta fase é puramente operacional: os containers sobem, ficam saudáveis, e você consegue acessar a UI/API de cada um.

## O que vai para este arquivo

Crie `docker-compose.yml` na raiz do projeto (`~/repos/aviation-lakehouse/docker-compose.yml`). Também crie um `.env` (baseado em um `.env.example` que você documenta) com as credenciais do MinIO — nunca hardcode senha direto no compose.

## Serviços necessários

### 1. `minio` — object storage (S3-compatible)

- Imagem: `minio/minio` (tag `latest` é aceitável para portfólio, mas fixar uma tag específica é boa prática — decida e documente por quê)
- Comando: precisa rodar o servidor MinIO com console habilitado numa porta separada da API
- Portas: uma para a API S3 (convenção: 9000), uma para o console web (convenção: 9001)
- Variáveis de ambiente: usuário e senha root (vêm do `.env`)
- Volume: monte um volume nomeado para persistir os dados entre restarts (senão você perde o bucket/tabelas toda vez que reiniciar)

**Armadilha comum:** esquecer o `--console-address` no comando faz o MinIO escolher uma porta aleatória para o console, dificultando acessar depois.

### 2. `minio-init` — cria o bucket automaticamente

Esse serviço não fica rodando — ele sobe, faz uma tarefa, e sai (`restart: "no"` ou similar).

- Imagem: `minio/mc` (o CLI cliente do MinIO)
- Precisa: esperar o `minio` estar pronto antes de tentar configurar (veja "healthcheck" abaixo — sem isso, a race condition é o `mc` tentando se conectar antes do MinIO estar de pé)
- Lógica: configurar um "alias" apontando para o serviço `minio` (usando o nome do serviço Docker como hostname, já que estão na mesma rede), depois criar o bucket `warehouse` se ele ainda não existir
- Dica: `mc mb` falha se o bucket já existe — ou você ignora o erro, ou usa uma verificação antes

**Conceito importante — healthcheck**: no Docker Compose, `depends_on` sozinho só garante que o container *iniciou*, não que o serviço *está pronto para receber requisições*. Para o MinIO, você precisa de um `healthcheck` (ex: curl no endpoint `/minio/health/live`) e fazer o `minio-init` depender da condição `service_healthy`, não apenas do container estar rodando.

### 3. `nessie` — catálogo REST do Iceberg

- Imagem: `ghcr.io/projectnessie/nessie`
- Porta: API REST (convenção: 19120)
- Variável de ambiente para escolher o tipo de version store: para começar, use armazenamento em memória (mais simples, mas os dados do catálogo somem a cada restart — documente essa limitação; RocksDB fica como possível melhoria depois)

### 4. `kafka` — streaming, modo KRaft (sem ZooKeeper)

Esta é a parte mais delicada da Fase 0. Kafka em modo KRaft precisa saber, na primeira inicialização, que ele mesmo é tanto broker quanto controller (papel combinado, único node).

- Imagem: use a imagem oficial `apache/kafka` (já vem pronta pra KRaft, não precisa de imagens de terceiros)
- Portas: uma para clientes externos (fora da rede Docker) se você quiser acessar do host, e a porta interna que outros containers (Spark, o poller) vão usar
- Variáveis de ambiente que você vai precisar pesquisar e entender (não apenas copiar):
  - Papel do node (`broker` + `controller` combinados, já que é single-node)
  - ID do node
  - Quem são os "voters" do quorum do controller (em single-node, é ele mesmo)
  - Listeners: você precisa de pelo menos dois listeners distintos — um para comunicação *dentro* da rede Docker (outros containers falando `kafka:9092`) e um para quem acessa de *fora* (seu terminal WSL, se quiser testar com um client local). Esse é o ponto onde mais gente erra: se configurar só um listener "de fora", os containers Spark/poller não conseguem se conectar usando o hostname interno.
- Cluster ID: KRaft exige um cluster ID formatado de um jeito específico (UUID em base64) gerado uma única vez. Pesquise `kafka-storage.sh random-uuid` ou equivalente.

**Não copie um docker-compose de exemplo da internet sem entender essas variáveis** — é exatamente o tipo de config que, se você só copiar, nunca vai saber debugar quando quebrar.

### 5. `kafka-ui` (Kafbat) — interface visual

- Imagem: `ghcr.io/kafbat/kafka-ui`
- Porta: convenção 8080 (ajuste se conflitar com outro serviço seu)
- Variável de ambiente para apontar para o(s) bootstrap server(s) do Kafka, usando o hostname interno do Docker (`kafka:9092` ou a porta interna que você escolheu)

## Rede

Todos os serviços devem estar na mesma rede Docker (o Compose já cria uma rede padrão por projeto, então isso pode já funcionar sem configuração extra — mas vale confirmar que estão todos no mesmo arquivo compose).

## `.env.example`

Documente as variáveis que o `docker-compose.yml` espera, sem valores reais sensíveis:
```
MINIO_ROOT_USER=
MINIO_ROOT_PASSWORD=
```

## Critério de verificação (só avance para a Fase 1 quando tudo isso passar)

1. `docker compose up -d` sobe sem erros, `docker compose ps` mostra todos os serviços com status saudável/rodando
2. MinIO console acessível no navegador (porta do console), consegue logar com as credenciais do `.env`, e o bucket `warehouse` já existe (criado pelo `minio-init`)
3. `curl http://localhost:<porta-nessie>/api/v2/config` retorna um JSON de configuração
4. Kafbat UI acessível no navegador, mostra o cluster Kafka conectado (sem tópicos ainda — normal)
5. Bônus: criar um tópico de teste manualmente pela Kafbat UI e confirmar que aparece

## Quando travar

Antes de voltar ao chat, tente isolar o problema:
- `docker compose logs <nome-do-serviço>` — qual é o erro exato?
- O container está reiniciando em loop (`docker compose ps` mostra "Restarting")? Geralmente é uma variável de ambiente errada ou uma dependência que não subiu a tempo.
- Traga o log de erro específico, não só "não funcionou" — isso economiza rodadas de ida e volta.
