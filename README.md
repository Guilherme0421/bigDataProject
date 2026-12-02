# Pipeline de Dados: Qualidade do Ar

Projeto integrador da disciplina **Big Data e NoSQL** (IDP, 2026/2).

Este pipeline, orquestrado pelo Airflow, lê dados de sensores de qualidade do ar no MinIO e os envia pelo Kafka. Depois processa com PySpark, organiza em um Lakehouse Delta (Bronze, Silver e Gold), carrega no PostgreSQL e exibe em um dashboard Streamlit.

- [Manual de instalação](docs/instalacao.md)
- [Manual de uso](docs/uso.md)

## Dataset

O arquivo é o `pipeline/airquality.csv` (Air Quality, UCI), com 6.941 leituras horárias de poluentes e clima entre 03/2004 e 04/2005.

Os alertas seguem a Diretiva Europeia 2008/50/CE:
- NO₂ acima de 200 µg/m³ na hora;
- CO acima de 10 mg/m³ na média de 8 h.

## Arquitetura

```mermaid
flowchart LR
    subgraph AF[Apache Airflow]
        direction LR
        CSV[(MinIO<br/>CSV)] -->|producer| K[[Kafka]]
        K -->|PySpark| P[(MinIO<br/>Parquet)]
        K -->|PySpark| B[(Bronze)]
        B --> S[(Silver)]
        S --> G[(Gold)]
        S --> PG[(PostgreSQL)]
        G --> PG
    end
    PG --> ST[Streamlit]
```

Cada serviço tem seu próprio `docker-compose.yml`, e todos se comunicam pela rede `mybridge`.

| Tecnologia | Uso |
|---|---|
| MinIO | Data Lake: CSV de origem, Parquet e tabelas Delta |
| Kafka | Ingestão das leituras (tópico `sensor_raw`) |
| Spark / PySpark | Tratamento dos dados |
| Delta Lake | Lakehouse Bronze, Silver e Gold |
| Airflow | Orquestração do pipeline |
| PostgreSQL + pgAdmin | Consultas rápidas |
| Streamlit | Dashboard |

### DAG `airquality_pipeline`

```
create_kafka_topic → run_producer → run_spark_job → validate_output
  → bronze_ingest → silver_merge → gold_aggregations → load_postgres → validate_postgres
```

| Camada | Conteúdo |
|---|---|
| Bronze | Mensagens cruas do Kafka, acumuladas a cada execução |
| Silver | Dados tratados, atualizados com `MERGE` (sem duplicar) |
| Gold | Perfil por hora, resumo diário e alertas |

## Estrutura

```
airflow/     DAG, producer e jobs PySpark (dags/scripts/)
kafka/       Zookeeper, 2 brokers e Kafka UI
minio/       Data Lake
spark/       Jupyter e notebooks
postgres/    Banco de consulta, schema e pgAdmin
streamlit/   Dashboard
docs/        Manuais
start.sh     Sobe todos os serviços
stop.sh      Para todos os serviços
```

## Resultados

- 6.941 registros processados, sem perdas, em 14 partições ano/mês.
- 341 alertas de NO₂, com pico de 333 µg/m³. Nenhum alerta de CO.
- O NO₂ é mais alto entre 18h e 20h, horário de pico do trânsito.

## Principais decisões

| Decisão | Motivo |
|---|---|
| Kafka 7.7.1 em vez de 7.2.2 | A 7.2.2 falha em hosts com cgroup v2 |
| Imagem própria do Airflow com Java, PySpark e Delta | O Airflow executa os jobs com `spark-submit` |
| Tópico recriado a cada execução | Evita reler mensagens antigas |
| Silver com `MERGE` por `datetime` | Reprocessar não duplica dados |
| PostgreSQL chamado `postgres-dw` | Evita conflito com o banco interno do Airflow |
