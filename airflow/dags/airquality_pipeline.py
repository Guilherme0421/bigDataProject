"""
DAG do pipeline Air Quality (item 2e do projeto).

    create_kafka_topic >> run_producer >> run_spark_job >> validate_output

MinIO (CSV) -> Kafka (JSON) -> Spark (transformação) -> MinIO (Parquet)
Execução manual pela interface do Airflow (sem agendamento).
"""
import os
import time
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka1:9092,kafka2:9093").split(",")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "sensor_raw")
TOPIC_PARTITIONS = 1
TOPIC_REPLICATION = 2  # os dois brokers (kafka1 e kafka2) guardam uma cópia

SPARK_JOB = "/opt/airflow/dags/scripts/process_airquality.py"


def create_kafka_topic():
    """
    Recria o tópico a cada execução para que o lote processado contenha só os
    dados desta execução (sem duplicatas de execuções anteriores).
    """
    from kafka.admin import KafkaAdminClient, NewTopic
    from kafka.errors import TopicAlreadyExistsError

    admin = KafkaAdminClient(bootstrap_servers=KAFKA_SERVERS, client_id="airflow-create-topic")
    try:
        if KAFKA_TOPIC in admin.list_topics():
            print(f"Tópico '{KAFKA_TOPIC}' existe: apagando para recriar...")
            admin.delete_topics([KAFKA_TOPIC])

        # A exclusão é assíncrona: tenta criar até o broker liberar o nome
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
    """Publica o CSV do MinIO no Kafka. O retorno (nº de mensagens) vai para o XCom."""
    from producer import run_producer
    return run_producer()


def validate_output(ti):
    """Lê o Parquet gravado no MinIO e confere se o resultado é consistente."""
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


default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="airquality_pipeline",
    description="MinIO (CSV) -> Kafka -> Spark -> MinIO (Parquet)",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule_interval=None,  # execução manual
    catchup=False,
    tags=["airquality", "kafka", "spark", "minio"],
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
        bash_command=f"spark-submit --master local[2] {SPARK_JOB}",
    )

    t_validate = PythonOperator(
        task_id="validate_output",
        python_callable=validate_output,
    )

    t_create_topic >> t_producer >> t_spark >> t_validate
