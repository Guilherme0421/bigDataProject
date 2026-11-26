"""
Job PySpark do pipeline Air Quality (itens 2c e 2d do projeto).

Lê o tópico Kafka em batch, interpreta o JSON, renomeia colunas, converte tipos,
cria a coluna `datetime`, trata os dados e grava Parquet particionado no MinIO.
Versão em script do notebook spark/notebooks/01_processamento_airquality.ipynb.

Execução (tarefa run_spark_job da DAG):
    spark-submit --master local[2] /opt/airflow/dags/scripts/process_airquality.py
"""
import os

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka1:9092,kafka2:9093")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "sensor_raw")
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
OUTPUT_PATH = os.getenv("OUTPUT_PATH", "s3a://air-quality/processed/airquality/")

# Colunas do CSV de origem, na ordem original
SOURCE_COLUMNS = [
    "Date", "Time", "CO", "PT08.S1(CO)", "NMHC(GT)", "C6H6", "PT08.S2(NMHC)",
    "NOx", "PT08.S3(NOx)", "NO2", "PT08.S4(NO2)", "PT08.S5(O3)",
    "Temperature", "Relative_Humidity", "Absolute_Humidity",
]

# Nomes com "." e "()" viram snake_case, compatível com Parquet e SQL
RENAME = {
    "CO": "co",
    "PT08.S1(CO)": "pt08_s1_co",
    "NMHC(GT)": "nmhc_gt",
    "C6H6": "c6h6",
    "PT08.S2(NMHC)": "pt08_s2_nmhc",
    "NOx": "nox",
    "PT08.S3(NOx)": "pt08_s3_nox",
    "NO2": "no2",
    "PT08.S4(NO2)": "pt08_s4_no2",
    "PT08.S5(O3)": "pt08_s5_o3",
    "Temperature": "temperature",
    "Relative_Humidity": "relative_humidity",
    "Absolute_Humidity": "absolute_humidity",
}
MEASURES = list(RENAME.values())

# Colunas que o Parquet final deve ter (usado também na validação da DAG)
EXPECTED_COLUMNS = (
    ["kafka_offset", "kafka_timestamp", "datetime"] + MEASURES
    + ["processed_at", "year", "month"]
)


def build_spark_session(app_name: str = "airquality-processing", master: str = None) -> SparkSession:
    """
    SparkSession configurada para ler e gravar no MinIO via S3A.
    master=None mantém o valor passado pelo spark-submit (--master).
    """
    builder = SparkSession.builder.appName(app_name)
    if master:
        builder = builder.master(master)
    spark = (
        builder
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_kafka(spark: SparkSession):
    """Lê em batch tudo o que está no tópico no momento da execução."""
    return (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
    )


def transform(raw):
    """Parse do JSON, renomeação, tipos, datetime e tratamento."""
    json_schema = T.StructType([T.StructField(c, T.StringType()) for c in SOURCE_COLUMNS])

    parsed = raw.select(
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.from_json(F.col("value").cast("string"), json_schema).alias("data"),
    ).select("kafka_offset", "kafka_timestamp", "data.*")

    typed = parsed.select(
        "kafka_offset",
        "kafka_timestamp",
        F.to_timestamp(F.concat_ws(" ", "Date", "Time"), "dd/MM/yyyy HH.mm.ss").alias("datetime"),
        *[F.col(f"`{src}`").cast("double").alias(dst) for src, dst in RENAME.items()],
    )

    # -200 indica leitura ausente no dataset da UCI; registros sem data são descartados
    cleaned = typed.select(
        "kafka_offset", "kafka_timestamp", "datetime",
        *[F.when(F.col(c) == -200, None).otherwise(F.col(c)).alias(c) for c in MEASURES],
    ).filter(F.col("datetime").isNotNull())

    # Uma leitura por datetime: mantém a de maior offset (a mais recente no Kafka)
    latest_first = Window.partitionBy("datetime").orderBy(F.col("kafka_offset").desc())
    return (
        cleaned
        .withColumn("_rn", F.row_number().over(latest_first))
        .filter("_rn = 1")
        .drop("_rn")
        .withColumn("year", F.year("datetime"))
        .withColumn("month", F.month("datetime"))
        .withColumn("processed_at", F.current_timestamp())
    )


def main() -> None:
    spark = build_spark_session()

    raw = read_kafka(spark)
    total = raw.count()
    print(f"[job] Mensagens lidas do Kafka ({KAFKA_TOPIC}): {total}")
    if total == 0:
        raise RuntimeError(f"Tópico '{KAFKA_TOPIC}' vazio: nada para processar.")

    processed = transform(raw).cache()
    final_count = processed.count()
    print(f"[job] Registros após o tratamento: {final_count} (removidos: {total - final_count})")

    (
        processed
        .repartition("year", "month")  # um arquivo por partição
        .write
        .mode("overwrite")
        .partitionBy("year", "month")
        .parquet(OUTPUT_PATH)
    )
    print(f"[job] Parquet gravado em {OUTPUT_PATH}")

    spark.stop()


if __name__ == "__main__":
    main()
