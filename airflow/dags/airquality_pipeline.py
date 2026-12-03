import os
import time
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka1:9092,kafka2:9093").split(",")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "sensor_raw")
TOPIC_PARTITIONS = 1
TOPIC_REPLICATION = 2

SPARK_JOB = "/opt/airflow/dags/scripts/process_airquality.py"
LAKEHOUSE_JOB = "/opt/airflow/dags/scripts/lakehouse.py"
SPARK_SUBMIT = "spark-submit --master local[2]"

POSTGRES_CONN = {
    "host": os.getenv("POSTGRES_DW_HOST", "postgres-dw"),
    "port": 5432,
    "dbname": "airquality",
    "user": "admin",
    "password": "admin",
}


def create_kafka_topic():
    # criado novamente a cada execução para não acumular mensagens de execuções anteriores
    from kafka.admin import KafkaAdminClient, NewTopic
    from kafka.errors import TopicAlreadyExistsError

    admin = KafkaAdminClient(bootstrap_servers=KAFKA_SERVERS, client_id="airflow-create-topic")
    try:
        if KAFKA_TOPIC in admin.list_topics():
            print(f"Tópico '{KAFKA_TOPIC}' existe: apagando para recriar...")
            admin.delete_topics([KAFKA_TOPIC])

        # A exclusão do tópico é assíncrona no broker
        for attempt in range(1, 31):
            try:
                admin.create_topics([NewTopic(
                    name=KAFKA_TOPIC,
                    num_partitions=TOPIC_PARTITIONS,
                    replication_factor=TOPIC_REPLICATION,
                )])
                break
            except TopicAlreadyExistsError:
                print(f"Aguardando a exclusão do tópico anterior ({attempt}/30)...")
                time.sleep(2)
        else:
            raise RuntimeError(f"Não foi possível recriar o tópico '{KAFKA_TOPIC}'.")

        print(f"Tópico '{KAFKA_TOPIC}' criado: {TOPIC_PARTITIONS} partição(ões), "
              f"replicação {TOPIC_REPLICATION}.")
    finally:
        admin.close()


def run_producer_task():
    from producer import run_producer
    return run_producer()


def validate_output(ti):
    from scripts.process_airquality import (
        EXPECTED_COLUMNS, OUTPUT_PATH, build_spark_session,
    )

    sent = ti.xcom_pull(task_ids="run_producer")
    spark = build_spark_session("airquality-validation", master="local[1]")
    try:
        df = spark.read.parquet(OUTPUT_PATH)
        count = df.count()
        null_datetime = df.filter("datetime IS NULL").count()
        missing_columns = sorted(set(EXPECTED_COLUMNS) - set(df.columns))
        partitions = df.select("year", "month").distinct().count()
        period = df.selectExpr("min(datetime) AS inicio", "max(datetime) AS fim").first()

        print(f"Mensagens publicadas pelo producer: {sent}")
        print(f"Registros no Parquet:               {count}")
        print(f"Partições year/month:               {partitions}")
        print(f"Período:                            {period['inicio']} a {period['fim']}")

        errors = []
        if count == 0:
            errors.append("o Parquet está vazio")
        if sent is not None and count > sent:
            errors.append(f"há mais registros ({count}) do que mensagens publicadas ({sent})")
        if null_datetime:
            errors.append(f"{null_datetime} registros sem datetime")
        if missing_columns:
            errors.append(f"colunas ausentes: {missing_columns}")
        if partitions == 0:
            errors.append("nenhuma partição year/month encontrada")
        if errors:
            raise ValueError("Validação falhou: " + "; ".join(errors))

        if sent is not None and count < sent:
            print(f"Aviso: {sent - count} registros removidos no tratamento (duplicatas/sem data).")
        print("Validação OK.")
    finally:
        spark.stop()


def validate_postgres():
    import psycopg2

    checks = {
        "readings": "SELECT COUNT(*) FROM readings",
        "gold_hourly_profile": "SELECT COUNT(*) FROM gold_hourly_profile",
        "gold_daily_summary": "SELECT COUNT(*) FROM gold_daily_summary",
        "gold_alerts": "SELECT COUNT(*) FROM gold_alerts",
    }
    with psycopg2.connect(**POSTGRES_CONN) as conn, conn.cursor() as cur:
        counts = {}
        for table, sql in checks.items():
            cur.execute(sql)
            counts[table] = cur.fetchone()[0]
            print(f"{table:22s} {counts[table]} linhas")

        cur.execute("SELECT SUM(readings) FROM gold_daily_summary")
        daily_total = cur.fetchone()[0]

        cur.execute("SELECT rule, alerts, max_value FROM vw_alerts_by_month ORDER BY alerts DESC LIMIT 3")
        print("Meses com mais alertas:", cur.fetchall())

    errors = []
    if counts["readings"] == 0:
        errors.append("tabela readings vazia")
    if counts["gold_hourly_profile"] != 24:
        errors.append(f"perfil horário com {counts['gold_hourly_profile']} horas (esperado 24)")
    if daily_total != counts["readings"]:
        errors.append(f"soma do resumo diário ({daily_total}) diferente de readings ({counts['readings']})")
    if errors:
        raise ValueError("Validação do PostgreSQL falhou: " + "; ".join(errors))
    print("Validação OK.")


default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="airquality_pipeline",
    description="MinIO (CSV) -> Kafka -> Spark -> MinIO (Parquet) + Lakehouse Delta -> PostgreSQL",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=["airquality", "kafka", "spark", "minio", "delta", "postgres"],
) as dag:

    t_create_topic = PythonOperator(
        task_id="create_kafka_topic",
        python_callable=create_kafka_topic,
    )

    t_producer = PythonOperator(
        task_id="run_producer",
        python_callable=run_producer_task,
    )

    t_spark = BashOperator(
        task_id="run_spark_job",
        bash_command=f"{SPARK_SUBMIT} {SPARK_JOB}",
    )

    t_validate = PythonOperator(
        task_id="validate_output",
        python_callable=validate_output,
    )

    t_bronze = BashOperator(
        task_id="bronze_ingest",
        bash_command=f"{SPARK_SUBMIT} {LAKEHOUSE_JOB} bronze '{{{{ run_id }}}}'",
    )

    t_silver = BashOperator(
        task_id="silver_merge",
        bash_command=f"{SPARK_SUBMIT} {LAKEHOUSE_JOB} silver '{{{{ run_id }}}}'",
    )

    t_gold = BashOperator(
        task_id="gold_aggregations",
        bash_command=f"{SPARK_SUBMIT} {LAKEHOUSE_JOB} gold",
    )

    t_load_postgres = BashOperator(
        task_id="load_postgres",
        bash_command=f"{SPARK_SUBMIT} {LAKEHOUSE_JOB} postgres",
    )

    t_validate_postgres = PythonOperator(
        task_id="validate_postgres",
        python_callable=validate_postgres,
    )

    t_create_topic >> t_producer >> t_spark >> t_validate
    t_validate >> t_bronze >> t_silver >> t_gold >> t_load_postgres >> t_validate_postgres
