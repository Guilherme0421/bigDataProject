import io
import json
import os
import time

import boto3
import pandas as pd
from kafka import KafkaProducer

KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka1:9092,kafka2:9093").split(",")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "sensor_raw")
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
BUCKET = os.getenv("MINIO_BUCKET", "air-quality")
SOURCE_KEY = os.getenv("SOURCE_KEY", "raw/airquality.csv")


def read_source_csv() -> pd.DataFrame:
    s3 = boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
    )
    obj = s3.get_object(Bucket=BUCKET, Key=SOURCE_KEY)
    # tudo como texto: a conversão de tipos é feita no spark
    df = pd.read_csv(io.BytesIO(obj["Body"].read()), sep=";", dtype=str)
    return df.dropna(how="all")


def run_producer(delay: float = 0.0) -> int:
    df = read_source_csv()
    print(f"CSV lido do MinIO: s3://{BUCKET}/{SOURCE_KEY} ({len(df)} linhas)")

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_SERVERS,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        acks="all",
        retries=5,
    )

    sent = 0
    for record in df.to_dict(orient="records"):
        # NaN não é considerado JSON válido
        message = {k: (None if pd.isna(v) else v) for k, v in record.items()}
        key = f"{message.get('Date')}_{message.get('Time')}"
        producer.send(KAFKA_TOPIC, key=key, value=message)
        sent += 1
        if sent % 1000 == 0:
            print(f"{sent} mensagens enviadas...")
        if delay:
            time.sleep(delay)

    producer.flush()
    producer.close()
    print(f"Ingestão concluída: {sent} mensagens publicadas em '{KAFKA_TOPIC}'.")
    return sent


if __name__ == "__main__":
    run_producer()
