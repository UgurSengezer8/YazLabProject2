"""spark-kpi: traffic.raw'u okur, sim_time uzerinden kayan pencerelerle kavsak KPI'larini hesaplar,
sonucu traffic.kpi topic'ine yazar. Karar vermez.

Tum ayarlar ortam degiskenlerinden okunur (.env ile ayni adlar)."""
import os

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (DoubleType, IntegerType, LongType, StringType,
                               StructField, StructType)

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")
TOPIC_RAW = os.getenv("KAFKA_TOPIC_RAW", "traffic.raw")
TOPIC_KPI = os.getenv("KAFKA_TOPIC_KPI", "traffic.kpi")
WINDOW = os.getenv("KPI_WINDOW", "30 seconds")
SLIDE = os.getenv("KPI_SLIDE", "10 seconds")
WATERMARK = os.getenv("KPI_WATERMARK", "5 seconds")
CHECKPOINT = os.getenv("CHECKPOINT_DIR", "/tmp/checkpoints/spark-kpi")
STARTING_OFFSETS = os.getenv("KAFKA_STARTING_OFFSETS", "latest")
CONSOLE_DEBUG = os.getenv("KPI_CONSOLE", "1") == "1"

RAW_SCHEMA = StructType([
    StructField("run_id", StringType()),
    StructField("msg_id", StringType()),
    StructField("tls_id", StringType()),
    StructField("sim_time", DoubleType()),
    StructField("wall_ts_ms", LongType()),
    StructField("queue_len", IntegerType()),
    StructField("waiting_time_s", DoubleType()),
    StructField("mean_speed_ms", DoubleType()),
    StructField("occupancy_pct", DoubleType()),
    StructField("vehicle_count", IntegerType()),
])


def parse_raw(kafka_df):
    """Kafka value (JSON) -> kolonlar + sim_time'dan uretilen olay zamani."""
    return (kafka_df
            .select(F.from_json(F.col("value").cast("string"), RAW_SCHEMA).alias("m"))
            .select("m.*")
            .where(F.col("tls_id").isNotNull() & F.col("sim_time").isNotNull())
            .withColumn("event_time", F.timestamp_seconds(F.col("sim_time"))))


def compute_kpi(raw_df, window=WINDOW, slide=SLIDE):
    """Kavsak basina kayan pencere ortalamalari. window_start/end sim saniyesi olarak doner."""
    return (raw_df
            .groupBy(F.col("run_id"), F.col("tls_id"),
                     F.window("event_time", window, slide).alias("w"))
            .agg(F.avg("queue_len").alias("avg_queue"),
                 F.avg("waiting_time_s").alias("avg_wait_s"),
                 F.avg("mean_speed_ms").alias("avg_speed_ms"),
                 F.avg("occupancy_pct").alias("avg_occupancy_pct"),
                 F.max("wall_ts_ms").alias("max_src_wall_ts_ms"))
            # simulasyon basindaki yarim pencereleri (negatif baslangic) at
            .where(F.col("w.start") >= F.timestamp_seconds(F.lit(0)))
            .select("run_id", "tls_id",
                    F.col("w.start").cast("double").alias("window_start"),
                    F.col("w.end").cast("double").alias("window_end"),
                    F.round("avg_queue", 3).alias("avg_queue"),
                    F.round("avg_wait_s", 3).alias("avg_wait_s"),
                    F.round("avg_speed_ms", 3).alias("avg_speed_ms"),
                    F.round("avg_occupancy_pct", 3).alias("avg_occupancy_pct"),
                    "max_src_wall_ts_ms"))


def main():
    spark = SparkSession.builder.appName("spark-kpi").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "4")

    kafka_in = (spark.readStream.format("kafka")
                .option("kafka.bootstrap.servers", BOOTSTRAP)
                .option("subscribe", TOPIC_RAW)
                .option("startingOffsets", STARTING_OFFSETS)
                .option("failOnDataLoss", "false")
                .load())

    # append modu: her pencere watermark gectikten sonra TEK kez yazilir,
    # boylece decision-service ayni pencereyi iki kez saymaz.
    kpi = compute_kpi(parse_raw(kafka_in).withWatermark("event_time", WATERMARK))

    (kpi.select(F.col("tls_id").alias("key"),
                F.to_json(F.struct(*kpi.columns)).alias("value"))
        .writeStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("topic", TOPIC_KPI)
        .option("checkpointLocation", CHECKPOINT)
        .outputMode("append")
        .start())

    if CONSOLE_DEBUG:
        (kpi.writeStream.format("console").option("truncate", "false")
            .outputMode("append").start())

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
