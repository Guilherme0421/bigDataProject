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

SOURCE_COLUMNS = [
    "Date", "Time", "CO", "PT08.S1(CO)", "NMHC(GT)", "C6H6", "PT08.S2(NMHC)",
    "NOx", "PT08.S3(NOx)", "NO2", "PT08.S4(NO2)", "PT08.S5(O3)",
    "Temperature", "Relative_Humidity", "Absolute_Humidity",
]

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

EXPECTED_COLUMNS = (
    ["kafka_offset", "kafka_timestamp", "datetime"] + MEASURES
    + ["processed_at", "year", "month"]
)


def build_spark_session(app_name: str = "airquality-processing", master: str = None,
                        delta: bool = False) -> SparkSession:
    builder = SparkSession.builder.appName(app_name)
    if master:
        builder = builder.master(master)
    if delta:
        builder = (
            builder
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog",
                    "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        )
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
    return (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
    )


def transform(raw):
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

    # -200 é o código de leitura ausente no dataset da UCI
    cleaned = typed.select(
        "kafka_offset", "kafka_timestamp", "datetime",
        *[F.when(F.col(c) == -200, None).otherwise(F.col(c)).alias(c) for c in MEASURES],
    ).filter(F.col("datetime").isNotNull())

    # Em caso de duplicata, fica a leitura de maior offset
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
        .repartition("year", "month")
        .write
        .mode("overwrite")
        .partitionBy("year", "month")
        .parquet(OUTPUT_PATH)
    )
    print(f"[job] Parquet gravado em {OUTPUT_PATH}")

    spark.stop()


if __name__ == "__main__":
    main()
