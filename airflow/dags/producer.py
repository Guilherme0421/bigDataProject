"""
Producer Kafka do pipeline Air Quality (item 2b do projeto).

Lê o CSV de origem armazenado no MinIO e publica cada linha como uma
mensagem JSON no tópico Kafka. Os valores são enviados como texto, sem
conversão de tipos: o tratamento fica a cargo do job PySpark (item 2c).

Uso:
  - pela DAG do Airflow: PythonOperator(python_callable=run_producer)
  - pelo terminal, para teste:  python producer.py
"""
import io
import json
import os
import time

import boto3
import pandas as pd
from kafka import KafkaProducer

# Endereços na rede mybridge (podem ser sobrescritos por variáveis de ambiente)
KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka1:9092,kafka2:9093").split(",")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "sensor_raw")
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
BUCKET = os.getenv("MINIO_BUCKET", "air-quality")
SOURCE_KEY = os.getenv("SOURCE_KEY", "raw/airquality.csv")


def read_source_csv() -> pd.DataFrame:
    """Baixa o CSV de origem do MinIO e devolve um DataFrame só com textos."""
    s3 = boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
    )
    obj = s3.get_object(Bucket=BUCKET, Key=SOURCE_KEY)
    # dtype=str mantém o dado bruto (ex.: "18.00.00", "2.6"); vazios viram NaN
    df = pd.read_csv(io.BytesIO(obj["Body"].read()), sep=";", dtype=str)
    # Remove linhas totalmente vazias, comuns no fim do arquivo original
    return df.dropna(how="all")


def run_producer(delay: float = 0.0) -> int:
    """
    Publica cada linha do CSV como JSON no tópico Kafka.

    delay: pausa em segundos entre mensagens (0 = lote; > 0 simula um sensor
    enviando leituras ao longo do tempo).
    Retorna o número de mensagens enviadas (fica no XCom do Airflow).
    """
    df = read_source_csv()
    print(f"CSV lido do MinIO: s3://{BUCKET}/{SOURCE_KEY} ({len(df)} linhas)")

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_SERVERS,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        acks="all",  # só confirma depois que o líder e as réplicas gravaram
        retries=5,
    )

    sent = 0
    for record in df.to_dict(orient="records"):
        # NaN não é JSON válido: campos vazios vão como null
        message = {k: (None if pd.isna(v) else v) for k, v in record.items()}
        key = f"{message.get('Date')}_{message.get('Time')}"
        producer.send(KAFKA_TOPIC, key=key, value=message)
        sent += 1
        if sent % 1000 == 0:
            print(f"{sent} mensagens enviadas...")
        if delay:
            time.sleep(delay)

    producer.flush()  # garante que tudo saiu do buffer antes de terminar
    producer.close()
    print(f"Ingestão concluída: {sent} mensagens publicadas em '{KAFKA_TOPIC}'.")
    return sent


if __name__ == "__main__":
    run_producer()
