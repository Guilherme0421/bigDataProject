# Pipeline de Dados: Qualidade do Ar

Projeto integrador da disciplina **Big Data e NoSQL** (IDP, 2026/2).

Este pipeline de dados é containerizado e orquestrado pelo Airflow. Ele lê leituras de sensores de qualidade do ar a partir de um Data Lake (MinIO), transmite os dados pelo Kafka, processa com PySpark e organiza o resultado em um Lakehouse Delta (Bronze, Silver e Gold). As tabelas analíticas são carregadas no PostgreSQL e consumidas por um dashboard em Streamlit.

| Documento | Conteúdo |
|---|---|
| [docs/instalacao.md](docs/instalacao.md) | Requisitos, primeira instalação, scripts de subida e problemas comuns |
| [docs/uso.md](docs/uso.md) | Acessos, execução da DAG, consulta dos resultados e execução manual das etapas |

## 1. Problema e dataset

O objetivo é monitorar poluentes urbanos e identificar quando passam dos limites legais, a partir de leituras horárias de sensores.

| Item | Valor |
|---|---|
| Arquivo | `pipeline/airquality.csv` (separador `;`) |
| Origem | Air Quality (UCI): estação de monitoramento em uma cidade italiana |
| Volume | 6.941 leituras horárias, 15 colunas |
| Período | 10/03/2004 a 04/04/2005 |
| Variáveis | CO, NMHC, C6H6, NOx, NO₂, respostas de 5 sensores (PT08.*), temperatura e umidade |

Os alertas seguem os limites da **Diretiva Europeia 2008/50/CE**:

| Regra | Condição |
|---|---|
| `NO2_1H` | NO₂ horário acima de 200 µg/m³ |
| `CO_8H` | Média móvel de 8 h do CO acima de 10 mg/m³, com ao menos 6 leituras na janela |

## 2. Arquitetura

```mermaid
flowchart LR
    subgraph AF[Apache Airflow · DAG airquality_pipeline]
        direction LR
        CSV[(MinIO<br/>raw/airquality.csv)] -->|producer<br/>JSON| K[[Kafka<br/>tópico sensor_raw]]
        K -->|PySpark| P[(MinIO<br/>Parquet)]
        K -->|PySpark| B[(Bronze<br/>Delta)]
        B -->|MERGE| S[(Silver<br/>Delta)]
        S --> G[(Gold<br/>Delta)]
        S --> PG[(PostgreSQL)]
        G --> PG
    end
    PG --> ST[Streamlit<br/>dashboard]
    PG --> PA[pgAdmin]
```

Todos os serviços rodam em contêineres Docker, cada um com o próprio `docker-compose.yml`, conectados pela rede externa `mybridge`.

| Componente | Papel | Endereço interno | Acesso pelo host |
|---|---|---|---|
| MinIO | Data Lake: CSV de origem, Parquet e tabelas Delta | `minio:9000` | http://localhost:9001 |
| Kafka (2 brokers + Zookeeper) | Ingestão e mensageria | `kafka1:9092`, `kafka2:9093` | Kafka UI: http://localhost:8083 |
| Spark + Jupyter | Exploração e notebooks | `spark` | http://localhost:8889 |
| Airflow (LocalExecutor) | Orquestração; executa os jobs PySpark com `spark-submit` | `airflow-webserver`, `airflow-scheduler` | http://localhost:8080 |
| PostgreSQL | Camada de consulta rápida | `postgres-dw:5432` | `localhost:5432` |
| pgAdmin | Administração do PostgreSQL | `pgadmin` | http://localhost:5050 |
| Streamlit | Dashboard | `streamlit` | http://localhost:8501 |

### Fluxo da DAG

```
create_kafka_topic → run_producer → run_spark_job → validate_output
  → bronze_ingest → silver_merge → gold_aggregations → load_postgres → validate_postgres
```

As quatro primeiras tarefas formam o pipeline base do enunciado: MinIO → Kafka → Spark → Parquet. As cinco seguintes formam a evolução da arquitetura.

### Tratamento dos dados (Spark)

- Leitura do tópico Kafka em lote, do primeiro ao último offset.
- Conversão do JSON e renomeação das colunas para `snake_case` (`PT08.S1(CO)` → `pt08_s1_co`).
- Criação do `datetime` a partir de `Date` e `Time`, e conversão das medições para `double`.
- O valor `-200`, que marca leitura ausente no dataset original, é convertido em nulo.
- Remoção de duplicatas por `datetime`, mantendo a mensagem de maior offset.
- Gravação em Parquet particionado por `year` e `month`.

### Lakehouse (Delta Lake)

| Camada | Caminho no MinIO | Escrita | Conteúdo |
|---|---|---|---|
| Bronze | `lakehouse/bronze/airquality` | Append | Mensagens cruas do Kafka, com `ingestion_id` (o `run_id` da DAG) e horário de ingestão |
| Silver | `lakehouse/silver/airquality` | `MERGE` por `datetime` | Dados tratados, sem duplicatas, particionados por ano e mês |
| Gold | `lakehouse/gold/hourly_profile` | Overwrite | Médias por hora do dia |
| Gold | `lakehouse/gold/daily_summary` | Overwrite | Resumo diário, com o número de alertas |
| Gold | `lakehouse/gold/alerts` | Overwrite | Leituras que violam as regras `NO2_1H` e `CO_8H` |

A Bronze guarda o histórico de todas as ingestões. A Silver é idempotente: reprocessar o mesmo arquivo atualiza as linhas sem duplicar, e cada execução gera uma versão consultável por time travel.

### PostgreSQL

| Objeto | Origem | Uso |
|---|---|---|
| `readings` | Silver | Série horária completa |
| `gold_hourly_profile`, `gold_daily_summary`, `gold_alerts` | Gold | Consultas analíticas |
| `vw_monthly_summary`, `vw_alerts_by_month` | Views | Agregações mensais |

O esquema é criado por `postgres/init/01_schema.sql`, com chaves primárias e índices. A carga usa `overwrite` com `truncate`, que mantém a estrutura, os índices e as views.

### Dashboard

O Streamlit consulta apenas o PostgreSQL. Ele tem filtros por mês ou dia, faixa de horário e tipo de alerta, e três abas: **Monitoramento**, **Exploração** e **Eventos**.

## 3. Tecnologias

| Tecnologia | Versão | Uso |
|---|---|---|
| Docker / Docker Compose | v2 | Conteinerização |
| MinIO | RELEASE.2025-10-15 | Armazenamento de objetos (S3) |
| Apache Kafka (Confluent) | 7.7.1 | Mensageria |
| Apache Spark / PySpark | 3.5.8 | Processamento |
| Delta Lake | 3.2.1 | Lakehouse (ACID, MERGE, time travel) |
| Apache Airflow | 2.6.0 (Python 3.9) | Orquestração |
| PostgreSQL | 16 | Banco de consulta |
| Streamlit + Plotly | 1.40 / 5.24 | Dashboard |

## 4. Estrutura do repositório

```
.
├── airflow/
│   ├── Dockerfile                  # Airflow + Java 17 + PySpark 3.5.8 + JARs
│   ├── docker-compose.yml
│   ├── requirements.txt
│   └── dags/
│       ├── airquality_pipeline.py  # DAG
│       ├── producer.py             # MinIO → Kafka
│       └── scripts/
│           ├── process_airquality.py   # Kafka → Parquet
│           └── lakehouse.py            # Bronze, Silver, Gold e carga no PostgreSQL
├── kafka/          # Zookeeper, 2 brokers e Kafka UI
├── minio/
├── postgres/
│   ├── init/01_schema.sql
│   └── pgadmin/servers.json
├── spark/
│   ├── Dockerfile
│   └── notebooks/
│       ├── 01_processamento_airquality.ipynb
│       └── 02_lakehouse_airquality.ipynb
├── streamlit/
│   └── app.py
├── pipeline/airquality.csv
├── docs/
├── start.sh
└── stop.sh
```

## 5. Início rápido

Com o ambiente já instalado ([docs/instalacao.md](docs/instalacao.md)):

```bash
./start.sh
```

Em seguida, dispare a DAG `airquality_pipeline` no Airflow (http://localhost:8080) e abra o dashboard em http://localhost:8501. Para parar tudo:

```bash
./stop.sh
```

## 6. Resultados

Os números abaixo são de uma execução completa da DAG:

| Métrica | Valor |
|---|---|
| Mensagens publicadas no Kafka | 6.941 |
| Registros no Parquet e na Silver | 6.941 (nenhuma perda no tratamento) |
| Partições ano/mês | 14 |
| Dias no resumo diário | 341 |
| Alertas `NO2_1H` | 341 (máximo de 333 µg/m³) |
| Alertas `CO_8H` | 0: a média de 8 h do CO não passou de 10 mg/m³ |
| Dia com mais alertas | 12/02/2005 (19 horas acima do limite) |
| Horários com maior NO₂ médio | 19h, 18h e 20h (pico de trânsito no fim da tarde) |

## 7. Decisões técnicas

| Onde | Decisão | Motivo |
|---|---|---|
| `kafka/docker-compose.yml` | Imagens Confluent de 7.2.2 para 7.7.1; `kafka-ui` fixada em v0.7.2 | A 7.2.2 traz um Java 11 com bug no cgroup v2, que derrubava o Zookeeper e os brokers. A 7.7.1 usa Java 17 e ainda suporta Zookeeper |
| `spark/Dockerfile` | Download do Spark pelo `archive.apache.org` | O Spark 3.5.8 saiu do mirror principal |
| `spark/Dockerfile` | JARs do conector Kafka incluídos no build | Segue a orientação do material de base: em ambiente conteinerizado, incluir os JARs na imagem em vez de baixar na execução |
| `airflow/docker-compose.yml` | Webserver e scheduler também na rede `mybridge` | No original, o Airflow não alcançava Kafka, MinIO e PostgreSQL |
| `airflow/Dockerfile` | Imagem própria com Java 17 (copiado da `eclipse-temurin`), PySpark 3.5.8, Delta e os JARs | O Airflow executa os jobs com `spark-submit` em modo local. O Debian bullseye da imagem base está sem suporte e o `apt` falha, por isso o Java vem de outra imagem |
| `airflow/Dockerfile` | PySpark instalado fora dos constraints do Airflow | Os constraints fixam o PySpark 3.4.0; a 3.5.8 mantém a mesma versão do contêiner Spark |
| `producer.py` | Publica o dado bruto (texto, vazio vira `null`), com `acks="all"` e chave `Date_Time` | A conversão de tipos é papel do Spark; `acks="all"` garante a gravação nas duas réplicas |
| `create_kafka_topic` | O tópico é recriado a cada execução | Evita que o Spark leia mensagens de execuções anteriores |
| `lakehouse.py` | Silver com `MERGE` por `datetime` | Reprocessar não duplica dados, e o histórico de versões fica disponível |
| `postgres/` | Serviço chamado `postgres-dw` | Evita conflito de nome com o PostgreSQL interno do Airflow (`postgres`) |
| `lakehouse.py` | Carga JDBC com `truncate` | Preserva as tabelas, os índices e as views criados pelo `init.sql` |
| `streamlit/` | Dashboard lê só do PostgreSQL | As agregações já saem prontas da Gold, e as consultas são rápidas |

O `post-setup.sh` do Airflow grava a chave Fernet dentro de `airflow/docker-compose.yml`. Num repositório público, ela deveria ficar em um arquivo `.env`.
