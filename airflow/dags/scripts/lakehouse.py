import os
import sys

from delta.tables import DeltaTable
from pyspark.sql import Window
from pyspark.sql import functions as F

from process_airquality import MEASURES, build_spark_session, read_kafka, transform

LAKEHOUSE = os.getenv("LAKEHOUSE_PATH", "s3a://air-quality/lakehouse")
BRONZE_PATH = f"{LAKEHOUSE}/bronze/airquality"
SILVER_PATH = f"{LAKEHOUSE}/silver/airquality"
GOLD_HOURLY_PATH = f"{LAKEHOUSE}/gold/hourly_profile"
GOLD_DAILY_PATH = f"{LAKEHOUSE}/gold/daily_summary"
GOLD_ALERTS_PATH = f"{LAKEHOUSE}/gold/alerts"

# Limites da Diretiva 2008/50/CE: NO2 horário e média móvel de 8 h de CO
NO2_HOURLY_LIMIT = float(os.getenv("NO2_HOURLY_LIMIT", "200"))
CO_8H_LIMIT = float(os.getenv("CO_8H_LIMIT", "10"))

JDBC_URL = os.getenv("POSTGRES_JDBC_URL", "jdbc:postgresql://postgres-dw:5432/airquality")
JDBC_PROPS = {
    "user": os.getenv("POSTGRES_USER", "admin"),
    "password": os.getenv("POSTGRES_PASSWORD", "admin"),
    "driver": "org.postgresql.Driver",
}


def bronze(spark, ingestion_id):
    raw = read_kafka(spark)
    batch = raw.select(
        F.col("key").cast("string").alias("key"),
        F.col("value").cast("string").alias("value"),
        "topic",
        "partition",
        "offset",
        "timestamp",
        F.lit(ingestion_id).alias("ingestion_id"),
        F.current_timestamp().alias("ingested_at"),
    )
    count = batch.count()
    if count == 0:
        raise RuntimeError("Nenhuma mensagem no Kafka para a camada Bronze.")
    batch.write.format("delta").mode("append").save(BRONZE_PATH)

    total = spark.read.format("delta").load(BRONZE_PATH).count()
    print(f"[bronze] {count} mensagens anexadas (ingestion_id={ingestion_id}); total na Bronze: {total}")


def silver(spark, ingestion_id):
    batch = spark.read.format("delta").load(BRONZE_PATH).filter(F.col("ingestion_id") == ingestion_id)
    if batch.limit(1).count() == 0:
        raise RuntimeError(f"Lote {ingestion_id} não encontrado na Bronze.")

    updates = transform(batch).withColumn("ingestion_id", F.lit(ingestion_id))

    if not DeltaTable.isDeltaTable(spark, SILVER_PATH):
        updates.write.format("delta").partitionBy("year", "month").save(SILVER_PATH)
        print(f"[silver] Tabela criada com {updates.count()} registros.")
        return

    (
        DeltaTable.forPath(spark, SILVER_PATH).alias("t")
        .merge(updates.alias("s"), "t.datetime = s.datetime")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    metrics = (
        DeltaTable.forPath(spark, SILVER_PATH).history(1)
        .select("version", "operationMetrics").first()
    )
    m = metrics["operationMetrics"]
    print(f"[silver] MERGE versão {metrics['version']}: "
          f"{m.get('numTargetRowsInserted')} inseridos, {m.get('numTargetRowsUpdated')} atualizados")


def gold(spark):
    readings = spark.read.format("delta").load(SILVER_PATH)

    hourly = (
        readings.groupBy(F.hour("datetime").alias("hour"))
        .agg(
            F.count("*").cast("int").alias("readings"),
            F.round(F.avg("co"), 2).alias("avg_co"),
            F.max("co").alias("max_co"),
            F.round(F.avg("no2"), 1).alias("avg_no2"),
            F.max("no2").alias("max_no2"),
            F.round(F.avg("nox"), 1).alias("avg_nox"),
            F.round(F.avg("c6h6"), 2).alias("avg_c6h6"),
            F.round(F.avg("temperature"), 1).alias("avg_temperature"),
            F.round(F.avg("relative_humidity"), 1).alias("avg_relative_humidity"),
        )
        .orderBy("hour")
    )

    # Janela de 8 h (a leitura atual e as 7 anteriores); exige ao menos 6 leituras válidas
    eight_hours = Window.orderBy(F.col("datetime").cast("long")).rangeBetween(-7 * 3600, 0)
    with_co_8h = (
        readings
        .withColumn("co_8h", F.avg("co").over(eight_hours))
        .withColumn("co_8h_n", F.count("co").over(eight_hours))
    )

    no2_alerts = readings.filter(F.col("no2") > NO2_HOURLY_LIMIT).select(
        "datetime",
        F.lit("NO2_1H").alias("rule"),
        F.lit("NO2").alias("pollutant"),
        F.col("no2").alias("value"),
        F.lit(NO2_HOURLY_LIMIT).alias("threshold"),
    )
    co_alerts = with_co_8h.filter((F.col("co_8h_n") >= 6) & (F.col("co_8h") > CO_8H_LIMIT)).select(
        "datetime",
        F.lit("CO_8H").alias("rule"),
        F.lit("CO").alias("pollutant"),
        F.round("co_8h", 2).alias("value"),
        F.lit(CO_8H_LIMIT).alias("threshold"),
    )
    alerts = no2_alerts.unionByName(co_alerts)

    alerts_per_day = alerts.groupBy(F.to_date("datetime").alias("date")).agg(
        F.count("*").cast("int").alias("alerts")
    )
    daily = (
        readings.groupBy(F.to_date("datetime").alias("date"))
        .agg(
            F.count("*").cast("int").alias("readings"),
            F.round(F.avg("co"), 2).alias("avg_co"),
            F.max("co").alias("max_co"),
            F.round(F.avg("no2"), 1).alias("avg_no2"),
            F.max("no2").alias("max_no2"),
            F.round(F.avg("c6h6"), 2).alias("avg_c6h6"),
            F.round(F.avg("temperature"), 1).alias("avg_temperature"),
            F.min("temperature").alias("min_temperature"),
            F.max("temperature").alias("max_temperature"),
            F.round(F.avg("relative_humidity"), 1).alias("avg_relative_humidity"),
        )
        .join(alerts_per_day, "date", "left")
        .fillna({"alerts": 0})
        .orderBy("date")
    )

    for name, df, path in [
        ("hourly_profile", hourly, GOLD_HOURLY_PATH),
        ("daily_summary", daily, GOLD_DAILY_PATH),
        ("alerts", alerts, GOLD_ALERTS_PATH),
    ]:
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path)
        print(f"[gold] {name}: {spark.read.format('delta').load(path).count()} linhas")


def load_postgres(spark):
    readings = spark.read.format("delta").load(SILVER_PATH).select(
        "datetime", *MEASURES, "year", "month"
    )
    tables = [
        ("readings", readings),
        ("gold_hourly_profile", spark.read.format("delta").load(GOLD_HOURLY_PATH)),
        ("gold_daily_summary", spark.read.format("delta").load(GOLD_DAILY_PATH)),
        ("gold_alerts", spark.read.format("delta").load(GOLD_ALERTS_PATH)),
    ]
    # truncate mantém tabelas, índices e views criados pelo init do PostgreSQL
    for table, df in tables:
        df.write.mode("overwrite").option("truncate", "true").jdbc(JDBC_URL, table, properties=JDBC_PROPS)
        print(f"[postgres] {table}: {df.count()} linhas")


def main():
    if len(sys.argv) < 2 or sys.argv[1] not in {"bronze", "silver", "gold", "postgres"}:
        raise SystemExit("uso: lakehouse.py bronze|silver <ingestion_id> | gold | postgres")
    step = sys.argv[1]

    spark = build_spark_session(f"airquality-lakehouse-{step}", delta=True)
    try:
        if step == "bronze":
            bronze(spark, sys.argv[2])
        elif step == "silver":
            silver(spark, sys.argv[2])
        elif step == "gold":
            gold(spark)
        else:
            load_postgres(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
