"""
Поток событий без потерь и задвоений.

Kafka (iot.events) -> Spark Structured Streaming:
  1. разбор JSON и валидация; битые сообщения -> DLQ (MinIO, parquet);
  2. весь валидный поток (в т.ч. дубли) -> bronze-лог в MinIO (parquet) — источник для replay;
  3. дедупликация внутри микро-батча (dropDuplicates) + идемпотентная запись в PostgreSQL
     (PRIMARY KEY event_id, ON CONFLICT DO NOTHING) — дубли между батчами гасит БД;
  4. пересчёт затронутых 1-минутных окон по event_time -> live_metrics (UPSERT).

Поздние события НЕ отбрасываются: событие любого возраста попадает в events,
а окно, которому оно принадлежит, пересчитывается заново.
"""
import os
from datetime import timedelta

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

KAFKA = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "iot.events")
LAKE = os.getenv("LAKE_PATH", "s3a://lake")
LATE_THRESHOLD_SEC = int(os.getenv("LATE_THRESHOLD_SEC", "600"))  # "поздно" = задержка > 10 минут

PG = dict(
    host=os.getenv("PG_HOST", "postgres"),
    port=int(os.getenv("PG_PORT", "5432")),
    dbname=os.getenv("PG_DB", "iot"),
    user=os.getenv("PG_USER", "iot"),
    password=os.getenv("PG_PASSWORD", "iot"),
)

PACKAGES = ",".join(
    [
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3",
        "org.apache.hadoop:hadoop-aws:3.3.4",
        "com.amazonaws:aws-java-sdk-bundle:1.12.262",
    ]
)

spark = (
    SparkSession.builder.appName("iot-events-stream")
    .config("spark.jars.packages", PACKAGES)
    .config("spark.jars.ivy", "/tmp/ivy")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.hadoop.fs.s3a.endpoint", os.getenv("S3_ENDPOINT", "http://minio:9000"))
    .config("spark.hadoop.fs.s3a.access.key", os.getenv("S3_ACCESS_KEY", "minio"))
    .config("spark.hadoop.fs.s3a.secret.key", os.getenv("S3_SECRET_KEY", "minio12345"))
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

schema = StructType(
    [
        StructField("event_id", StringType()),
        StructField("device_id", StringType()),
        StructField("metric", StringType()),
        StructField("value", DoubleType()),
        StructField("seq", LongType()),
        StructField("event_time", StringType()),  # "yyyy-MM-dd HH:mm:ss.SSS", UTC
    ]
)

raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")
    .option("failOnDataLoss", "false")
    .load()
)

parsed = raw.select(
    F.col("value").cast("string").alias("raw_value"),
    F.col("timestamp").alias("ingest_time"),  # processing-time: когда событие попало в Kafka
    F.from_json(F.col("value").cast("string"), schema).alias("e"),
)

# coalesce: если JSON не разобрался, e = NULL, условие даст NULL -> считаем невалидным
is_valid = F.coalesce(
    F.col("e.event_id").isNotNull()
    & F.col("e.device_id").isNotNull()
    & F.col("e.value").isNotNull()
    & F.col("e.seq").isNotNull()
    & F.to_timestamp(F.col("e.event_time")).isNotNull(),
    F.lit(False),
)

good = parsed.filter(is_valid).select(
    F.col("e.event_id").alias("event_id"),
    F.col("e.device_id").alias("device_id"),
    F.col("e.metric").alias("metric"),
    F.col("e.value").alias("value"),
    F.col("e.seq").alias("seq"),
    F.to_timestamp(F.col("e.event_time")).alias("event_time"),  # event-time: когда событие произошло
    F.col("ingest_time"),
).withColumn(
    "late_flag",
    (F.unix_timestamp("ingest_time") - F.unix_timestamp("event_time")) > F.lit(LATE_THRESHOLD_SEC),
)

bad = parsed.filter(~is_valid).select("raw_value", "ingest_time")

COLUMNS = ["event_id", "device_id", "metric", "value", "seq", "event_time", "ingest_time", "late_flag"]

INSERT_EVENTS = """
    INSERT INTO events (event_id, device_id, metric, value, seq, event_time, ingest_time, late_flag)
    VALUES %s
    ON CONFLICT (event_id) DO NOTHING
"""

UPSERT_LIVE = """
    INSERT INTO live_metrics (window_start, device_id, metric, cnt, avg_value, max_value, updated_at)
    SELECT date_trunc('minute', event_time), device_id, metric, count(*), avg(value), max(value), now()
    FROM events
    WHERE event_time >= %(t_from)s AND event_time < %(t_to)s
      AND date_trunc('minute', event_time) = ANY(%(minutes)s::timestamp[])
    GROUP BY 1, 2, 3
    ON CONFLICT (window_start, device_id, metric) DO UPDATE
      SET cnt = EXCLUDED.cnt,
          avg_value = EXCLUDED.avg_value,
          max_value = EXCLUDED.max_value,
          updated_at = now()
"""


def process_batch(df, batch_id):
    df = df.select(*COLUMNS).cache()
    try:
        if df.rdd.isEmpty():
            return

        # 1) bronze: весь валидный поток как есть (включая дубли). Путь содержит batch_id и
        #    перезаписывается целиком -> повторная обработка того же батча не плодит файлы.
        (
            df.withColumn("event_date", F.to_date("event_time"))
            .write.mode("overwrite")
            .partitionBy("event_date")
            .parquet(f"{LAKE}/bronze/batch_id={batch_id}")
        )

        # 2) дедуп внутри батча + идемпотентная запись в Postgres (демо-объём: collect на драйвер)
        rows = [tuple(r) for r in df.dropDuplicates(["event_id"]).collect()]
        minutes = sorted({r[5].replace(second=0, microsecond=0) for r in rows})

        conn = psycopg2.connect(**PG)
        try:
            with conn, conn.cursor() as cur:  # одна транзакция: events + live_metrics
                execute_values(cur, INSERT_EVENTS, rows, page_size=1000)
                # 3) пересчёт 1-минутных окон, которых коснулся батч (в т.ч. старых — для поздних событий)
                cur.execute(
                    UPSERT_LIVE,
                    {
                        "t_from": minutes[0],
                        "t_to": minutes[-1] + timedelta(minutes=1),
                        "minutes": minutes,
                    },
                )
        finally:
            conn.close()
    finally:
        df.unpersist()


q_events = (
    good.writeStream.foreachBatch(process_batch)
    .option("checkpointLocation", "/checkpoints/events")
    .trigger(processingTime="5 seconds")
    .start()
)

q_dlq = (
    bad.writeStream.format("parquet")
    .option("path", f"{LAKE}/dlq")
    .option("checkpointLocation", "/checkpoints/dlq")
    .trigger(processingTime="10 seconds")
    .start()
)

spark.streams.awaitAnyTermination()
