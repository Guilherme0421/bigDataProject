# Manual de uso

## Acessos

| Serviço | Endereço | Login |
|---|---|---|
| Airflow | http://localhost:8080 | `admin` / `admin` |
| MinIO | http://localhost:9001 | `minioadmin` / `minioadmin` |
| Kafka UI | http://localhost:8083 | — |
| Jupyter | http://localhost:8889 | token nos logs do contêiner `spark` |
| pgAdmin | http://localhost:5050 | senha do servidor: `admin` |
| Dashboard | http://localhost:8501 | — |

## Executar o pipeline

1. No Airflow, abra a DAG `airquality_pipeline`.
2. Clique em **Trigger DAG**.
3. Acompanhe a execução pela aba **Graph**. Ela leva cerca de 5 minutos.

| Tarefa | O que faz |
|---|---|
| `create_kafka_topic` | Recria o tópico `sensor_raw` |
| `run_producer` | Envia o CSV do MinIO para o Kafka |
| `run_spark_job` | Trata os dados e grava Parquet no MinIO |
| `validate_output` | Valida o Parquet |
| `bronze_ingest` | Grava as mensagens cruas na Bronze |
| `silver_merge` | Atualiza a Silver com `MERGE` |
| `gold_aggregations` | Gera as tabelas Gold |
| `load_postgres` | Carrega Silver e Gold no PostgreSQL |
| `validate_postgres` | Valida os dados no PostgreSQL |

Os logs de cada tarefa ficam em **Graph → tarefa → Log**.

## Ver os resultados

- **MinIO:** no bucket `air-quality`, as pastas `processed/` (Parquet) e `lakehouse/` (Bronze, Silver e Gold).
- **Jupyter:**
  - `01_processamento_airquality.ipynb` mostra o tratamento;
  - `02_lakehouse_airquality.ipynb` mostra as camadas Delta e o histórico de versões.
- **pgAdmin:** em `airquality → Schemas → public` ficam as tabelas `readings`, `gold_hourly_profile`, `gold_daily_summary` e `gold_alerts`, e as views `vw_monthly_summary` e `vw_alerts_by_month`.
- **Dashboard:** filtros por mês ou dia, faixa de horário e tipo de alerta, distribuídos em três abas: Monitoramento, Exploração e Eventos.
