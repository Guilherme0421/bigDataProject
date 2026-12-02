# Manual de uso

Pré-requisito: ambiente instalado e em execução ([instalacao.md](instalacao.md)).

## 1. Acessos

| Serviço | Endereço | Credenciais |
|---|---|---|
| Airflow | http://localhost:8080 | `admin` / `admin` |
| MinIO (console) | http://localhost:9001 | `minioadmin` / `minioadmin` |
| Kafka UI | http://localhost:8083 | — |
| Jupyter (Spark) | http://localhost:8889 | token nos logs do contêiner `spark` |
| pgAdmin | http://localhost:5050 | sem login; senha do servidor: `admin` |
| PostgreSQL | `localhost:5432`, banco `airquality` | `admin` / `admin` |
| Dashboard (Streamlit) | http://localhost:8501 | — |

## 2. Executar o pipeline

1. No Airflow, abra a DAG **`airquality_pipeline`**.
2. Ative a DAG (botão no canto superior esquerdo), se estiver pausada.
3. Clique em **Trigger DAG** (ícone ▶).
4. Acompanhe pela aba **Graph**. A execução completa leva de 4 a 5 minutos.

A DAG não tem agendamento (`schedule_interval=None`): cada execução é disparada manualmente.

### Tarefas

| # | Tarefa | O que faz |
|---|---|---|
| 1 | `create_kafka_topic` | Apaga e recria o tópico `sensor_raw` (1 partição, replicação 2), para não acumular mensagens de execuções anteriores |
| 2 | `run_producer` | Lê `raw/airquality.csv` no MinIO e publica cada linha como JSON no Kafka |
| 3 | `run_spark_job` | Lê o tópico com PySpark, trata os dados e grava Parquet em `processed/airquality/`, particionado por ano e mês |
| 4 | `validate_output` | Confere o Parquet: contagem, datas nulas, colunas e partições |
| 5 | `bronze_ingest` | Anexa as mensagens cruas do Kafka à tabela Delta Bronze, identificadas pelo `run_id` |
| 6 | `silver_merge` | Trata o lote e faz `MERGE` na Silver pela chave `datetime` |
| 7 | `gold_aggregations` | Recalcula as tabelas Gold: perfil horário, resumo diário e alertas |
| 8 | `load_postgres` | Carrega a Silver e as tabelas Gold no PostgreSQL |
| 9 | `validate_postgres` | Confere as contagens no PostgreSQL e a consistência entre as tabelas |

Para ver o resultado de uma tarefa, clique nela no Graph e abra **Log**. As linhas mais úteis são:

| Tarefa | Saída esperada |
|---|---|
| `run_producer` | `Ingestão concluída: 6941 mensagens` |
| `validate_output` | `Registros no Parquet: 6941`, `Partições year/month: 14`, `Validação OK.` |
| `silver_merge` | Primeira execução: `Tabela criada com 6941 registros.` Seguintes: `MERGE versão N: 0 inseridos, 6941 atualizados` |
| `validate_postgres` | Contagem de cada tabela e `Validação OK.` |

### Executar mais de uma vez

A partir da segunda execução:

- a Bronze ganha um novo lote (append), com histórico de todas as ingestões;
- a Silver não duplica registros: o `MERGE` atualiza as linhas já existentes;
- a Silver ganha uma nova versão no histórico do Delta, o que permite consultar versões anteriores (time travel).

## 3. Consultar os resultados

### MinIO

No bucket `air-quality`:

| Caminho | Conteúdo |
|---|---|
| `raw/airquality.csv` | Arquivo de origem |
| `processed/airquality/year=YYYY/month=M/` | Parquet tratado |
| `lakehouse/bronze/airquality/` | Tabela Delta Bronze |
| `lakehouse/silver/airquality/` | Tabela Delta Silver |
| `lakehouse/gold/hourly_profile/`, `daily_summary/`, `alerts/` | Tabelas Delta Gold |

As pastas `_delta_log/` guardam o histórico de versões de cada tabela Delta.

### Notebooks (Jupyter)

| Notebook | Conteúdo |
|---|---|
| `01_processamento_airquality.ipynb` | Leitura do Kafka, tratamento passo a passo, gravação e leitura do Parquet, consultas SQL |
| `02_lakehouse_airquality.ipynb` | Camadas Bronze, Silver e Gold, histórico da Silver (`DESCRIBE HISTORY`) e time travel |

Os dois dependem de a DAG ter sido executada. Rode-os com **Kernel → Restart Kernel and Run All Cells**.

### PostgreSQL (pgAdmin)

Em **Servers → airquality → Databases → airquality → Schemas → public**:

| Objeto | Tipo | Conteúdo |
|---|---|---|
| `readings` | Tabela | Leituras horárias tratadas (camada Silver) |
| `gold_hourly_profile` | Tabela | Médias por hora do dia (24 linhas) |
| `gold_daily_summary` | Tabela | Resumo por dia, com o número de alertas |
| `gold_alerts` | Tabela | Leituras que ultrapassaram os limites |
| `vw_monthly_summary` | View | Médias e máximos por mês |
| `vw_alerts_by_month` | View | Alertas por mês e por regra |

Exemplos de consulta (Query Tool, **F5** para executar):

```sql
SELECT * FROM gold_hourly_profile ORDER BY hour;
```

```sql
SELECT date, alerts, max_no2 FROM gold_daily_summary ORDER BY alerts DESC LIMIT 10;
```

```sql
SELECT * FROM vw_alerts_by_month ORDER BY alerts DESC;
```

### Dashboard (Streamlit)

O dashboard consulta somente o PostgreSQL e atualiza os dados a cada 5 minutos.

**Filtros (barra lateral)**

| Filtro | Uso |
|---|---|
| Buscar por | *Mês* (um mês ou todo o período) ou *Dia específico* |
| Faixa de horário | Restringe as leituras a um intervalo de horas, por exemplo 7h–10h |
| Tipo de alerta | NO₂ horário e/ou CO média de 8 h |

**Abas**

| Aba | Conteúdo |
|---|---|
| Monitoramento | Série do poluente escolhido (CO, NO₂ ou temperatura) com a linha do limite e o perfil médio por hora |
| Exploração | Dispersão temperatura × CO, correlação entre variáveis e tabela com download em CSV |
| Eventos | Alertas por hora do dia, lista de alertas e alertas por mês |

## 4. Executar etapas manualmente

Útil para testes ou para depurar uma tarefa isolada. Os comandos são executados a partir da raiz do repositório.

Criar o tópico:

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

Rodar o job Spark:

```bash
docker compose -f airflow/docker-compose.yml exec airflow-scheduler spark-submit --master local[2] /opt/airflow/dags/scripts/process_airquality.py
```

Rodar uma etapa do Lakehouse (`bronze` e `silver` exigem um identificador de lote; `gold` e `postgres` não):

```bash
docker compose -f airflow/docker-compose.yml exec airflow-scheduler spark-submit --master local[2] /opt/airflow/dags/scripts/lakehouse.py bronze teste_manual
```

```bash
docker compose -f airflow/docker-compose.yml exec airflow-scheduler spark-submit --master local[2] /opt/airflow/dags/scripts/lakehouse.py silver teste_manual
```

```bash
docker compose -f airflow/docker-compose.yml exec airflow-scheduler spark-submit --master local[2] /opt/airflow/dags/scripts/lakehouse.py gold
```

```bash
docker compose -f airflow/docker-compose.yml exec airflow-scheduler spark-submit --master local[2] /opt/airflow/dags/scripts/lakehouse.py postgres
```
