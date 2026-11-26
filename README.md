# bigDataProject — Pipeline Air Quality

Projeto integrador da disciplina **Big Data e NoSQL** (IDP, 2026/2).

> **Este README é um guia de trabalho.** Ele registra o andamento, as decisões e
> como reproduzir o ambiente. Na entrega, vira o README final, com a descrição do
> problema, as tecnologias, as justificativas, as instruções e os resultados
> (item 7e do enunciado).

Base: pastas `airflow`, `kafka`, `minio`, `spark` e `pipeline` do repositório
do professor (`idp-bigdata`).

---

## 1. Objetivo e arquitetura

Montar um pipeline de dados funcional, integrado e automatizado:

```text
                  Apache Airflow (orquestração e validação)
        ┆                  ┆                   ┆                   ┆
        ▼                  ▼                   ▼                   ▼
  MinIO (CSV)  ──▶  Kafka (JSON)  ──▶  Spark (transformação)  ──▶  MinIO (Parquet)
  raw/airquality.csv   sensor_raw                                processed/airquality/
```

| Componente | Papel | Endereço interno (rede `mybridge`) | Acesso pelo host |
|---|---|---|---|
| MinIO | Data Lake: CSV de origem e Parquet de saída | `http://minio:9000` | http://localhost:9001 (`minioadmin`/`minioadmin`) |
| Kafka (2 brokers + Zookeeper) | Ingestão e mensageria | `kafka1:9092`, `kafka2:9093` | Kafka UI: http://localhost:8083 |
| Spark + Jupyter | Processamento com PySpark | `spark` | Jupyter: http://localhost:8889 |
| Airflow (LocalExecutor + Postgres) | Orquestração da DAG | `airflow-webserver`, `airflow-scheduler` | http://localhost:8080 (`admin`/`admin`) |

Dataset: `pipeline/airquality.csv`. São 6.941 leituras horárias de sensores entre
10/03/2004 e 04/04/2005, separadas por `;`. A coluna `NMHC(GT)` tem valores vazios.

---

## 2. Andamento

| Item do enunciado | Etapa | Status |
|---|---|---|
| 2a | Ambiente Docker na rede `mybridge` | ✅ Concluído |
| 2b | Producer Python: MinIO → Kafka (JSON) | ✅ Concluído: 6.941 mensagens em `sensor_raw` |
| 2c | Processamento PySpark (Kafka → tratamento) | ⏳ Próximo |
| 2d | Armazenamento em Parquet no MinIO | ⬜ |
| 2e | DAG no Airflow: `create_kafka_topic → run_producer → run_spark_job → validate_output` | ⬜ |
| 2f | Validação da execução completa | ⬜ |
| 3 | Evolução da arquitetura (a definir) | ⬜ |
| 7 | Entrega: diagrama, evidências, README final, `.zip` | ⬜ |

---

## 3. Como subir o ambiente

Rode os comandos a partir da raiz do repositório, nesta ordem. Neste computador
o Docker precisa de `sudo`.

### 3.1 Rede

```bash
docker network create mybridge || true
```

### 3.2 MinIO

```bash
cd minio && docker compose up -d && cd ..
```

No console (http://localhost:9001):

1. Crie o bucket `air-quality`.
2. Crie o caminho `raw`.
3. Faça upload de `pipeline/airquality.csv`, que fica em `air-quality/raw/airquality.csv`.

### 3.3 Kafka

```bash
cd kafka && docker compose up -d && cd ..
```

Para conferir, os dois brokers devem responder:

```bash
docker compose -f kafka/docker-compose.yml exec kafka1 kafka-broker-api-versions --bootstrap-server kafka1:9092 | grep -E '^kafka'
```

### 3.4 Spark + Jupyter

```bash
cd spark && ./permissions.sh && docker compose up -d --build && cd ..
```

Para pegar o token do Jupyter (abra na porta **8889**):

```bash
docker compose -f spark/docker-compose.yml logs spark | grep -E 'lab\?token=' | tail -1
```

### 3.5 Airflow

Só na primeira vez:

```bash
cd airflow
chmod +x *.sh
sudo ./pre-setup.sh      # cria pastas, inicializa o banco e o usuário admin
sudo ./post-setup.sh     # gera a chave Fernet e grava no docker-compose.yml
sudo chown $USER:$USER docker-compose.yml fernet_key.txt
sudo chown -R $USER:$USER dags plugins
```

Para subir ou atualizar (faz o build da imagem própria com as bibliotecas do pipeline):

```bash
docker compose up -d --build
```

### 3.6 Conferir a integração (item 2a)

```bash
docker network inspect mybridge --format '{{range .Containers}}{{.Name}} {{end}}'
```

O teste abaixo abre conexões de dentro do Airflow até o Kafka e o MinIO:

```bash
docker compose -f airflow/docker-compose.yml exec airflow-scheduler python -c "import socket; [print(h, p, 'OK') or socket.create_connection((h, p), 3).close() for h, p in [('kafka1', 9092), ('kafka2', 9093), ('minio', 9000)]]"
```

---

## 4. Executar etapas manualmente (testes)

Criar o tópico. Na DAG, isso é a tarefa `create_kafka_topic`:

```bash
docker exec kafka-kafka1-1 kafka-topics --bootstrap-server kafka1:9092 --create --if-not-exists --topic sensor_raw --partitions 1 --replication-factor 2
```

Rodar o producer:

```bash
docker compose -f airflow/docker-compose.yml exec airflow-scheduler python /opt/airflow/dags/producer.py
```

Conferir quantas mensagens há no tópico:

```bash
docker exec kafka-kafka1-1 kafka-get-offsets --bootstrap-server kafka1:9092 --topic sensor_raw
```

Ler a primeira mensagem:

```bash
docker exec kafka-kafka1-1 kafka-console-consumer --bootstrap-server kafka1:9092 --topic sensor_raw --from-beginning --max-messages 1 --property print.key=true
```

> Cada execução do producer publica todas as linhas de novo. Na DAG, o tópico vai
> ser recriado a cada execução, para evitar duplicatas.

---

## 5. Decisões técnicas e ajustes no material de base

Estes registros são as justificativas que entram no README final.

| Onde | Mudança | Motivo |
|---|---|---|
| `kafka/docker-compose.yml` | `cp-zookeeper`/`cp-kafka` de `7.2.2` para `7.7.1`; `kafka-ui` de `latest` para `v0.7.2`; removida a linha `version` | A 7.2.2 traz um Java 11 antigo com bug no **cgroup v2** (`NullPointerException` em `CgroupV2Subsystem`). O Zookeeper morria ao iniciar e derrubava os brokers. A 7.7.1 usa Java 17 e ainda suporta Zookeeper. Fixar a versão da UI garante reprodutibilidade |
| `spark/Dockerfile` | Download do Spark de `downloads.apache.org` para `archive.apache.org` | O Spark 3.5.8 saiu do mirror principal (404). O `archive` guarda todas as versões de forma permanente |
| `spark/Dockerfile` | JARs do conector Kafka (`spark-sql-kafka-0-10`, `spark-token-provider-kafka-0-10`, `kafka-clients 3.4.1`, `commons-pool2`) em `/usr/local/spark/jars/` | Necessário para `spark.read.format("kafka")`. Segue a orientação do professor (`delta/README.md`): em ambiente conteinerizado, incluir o JAR no build em vez de `spark.jars.packages`. Assim o job não depende de download na execução nem de `--packages` no `spark-submit` |
| `airflow/docker-compose.yml` | Webserver e scheduler também na rede `mybridge` | No original, o Airflow ficava isolado na `airflow-net` e não alcançava o Kafka nem o MinIO (item 2a) |
| `airflow/Dockerfile` + `requirements.txt` | Imagem própria (`airflow-bigdata:2.6.0`) com `kafka-python`, `boto3` e `pandas`, instalados com os constraints oficiais do Airflow 2.6 | A imagem oficial não tem o cliente Kafka. O build instala uma vez só. A alternativa `_PIP_ADDITIONAL_REQUIREMENTS` reinstala a cada subida e a documentação do Airflow a indica só para testes |
| `airflow/dags/producer.py` | Baseado no exemplo `load_csv_to_kafka` do `pipeline/README.md` do professor. Lê o CSV do MinIO (`boto3` + pandas) e publica JSON com `kafka-python` | Segue a arquitetura do enunciado (origem no MinIO). Envia o dado **bruto** (texto, vazio vira `null`), porque a conversão de tipos é papel do Spark. Usa `acks="all"`, chave `Date_Time` e não tem `sleep` (lote) |
| `.gitignore` | Ignora dados do MinIO, logs e banco do Airflow, config do Jupyter e `fernet_key.txt` | Não versionar estado dos contêineres nem segredos |

> **Atenção:** o `post-setup.sh` grava a chave Fernet dentro do
> `airflow/docker-compose.yml`. Num repositório público, ela deveria ir para um `.env`.

---

## 6. Problemas encontrados

| Sintoma | Causa | Solução |
|---|---|---|
| Kafka UI carregando sem parar; `kafka1` em `Exited (1)` com `UnknownHostException: zookeeper` | O Zookeeper caía antes (bug do Java no cgroup v2) | Atualizar as imagens para 7.7.1 (seção 5) e rodar `docker compose down -v && docker compose up -d` |
| `docker ps` mostra o broker `Up`, mas ele não responde | O broker fica alguns segundos tentando o Zookeeper antes de cair | Conferir com `docker compose ps -a` |
| `ModuleNotFoundError: No module named 'kafka'` no Airflow | Os contêineres ainda usavam a imagem oficial | `docker compose build && docker compose up -d --force-recreate` |
| Permissão negada ao editar `airflow/dags` | A pasta foi criada com dono `50000` pelo `pre-setup.sh` | `sudo chown -R $USER:$USER dags plugins` (o Airflow só precisa ler) |

---

## 7. Evidências para a entrega (item 7d)

Guarde os prints e logs em uma pasta `evidencias/`:

- [ ] `docker ps` com todos os contêineres e `docker network inspect mybridge`
- [ ] Teste de conectividade Airflow → Kafka/MinIO (três `OK`)
- [ ] MinIO: bucket `air-quality` com `raw/airquality.csv`
- [ ] Kafka UI: 2 brokers online e tópico `sensor_raw` com mensagens
- [ ] Saída do producer (`Ingestão concluída: 6941 mensagens`) e `kafka-get-offsets`
- [ ] Notebook Spark executado
- [ ] MinIO: Parquet em `processed/airquality/`
- [ ] DAG executada no Airflow (Graph e logs das tarefas)
- [ ] Funcionalidades adicionais

---

## 8. Próximos passos

1. **2c/2d:** notebook `spark/notebooks/01_processamento_airquality.ipynb` lendo
   o Kafka em batch, renomeando colunas, convertendo tipos, criando `datetime`,
   removendo duplicatas e gravando Parquet particionado em
   `s3a://air-quality/processed/airquality/`. O conector Kafka já está na
   imagem do Spark.
2. Passar o notebook para um job `.py` executável.
3. **2e:** DAG com as quatro tarefas, incluindo a forma de o Airflow disparar
   o job no contêiner do Spark.
4. **3:** escolher as funcionalidades de evolução (Lakehouse Bronze/Silver/Gold,
   banco para consultas, API, dashboard…).
