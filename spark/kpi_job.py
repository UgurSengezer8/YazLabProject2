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
    StructField("queue_main", IntegerType()),   # ana yondeki duran arac (sumo-bridge ekliyor)
    StructField("queue_side", IntegerType()),   # yan yondeki duran arac
])

# Her kosuda sim_time 0'dan baslar. Watermark tum kosular icin ortak oldugundan, yeni kosunun
# ilk pencereleri "gec" sayilip atilirdi. Bu yuzden olay zamanini kosuya ozel bir tabana oturtuyoruz:
# run_id sonundaki baslangic zamani (AAGGSSddss) -> epoch saniye x RUN_BASE_SCALE + sim_time.
# Ardisik kosularin tabanlari arasinda simulasyon suresinden (3600 sn) cok daha fazla fark olur.
RUN_BASE_SCALE = int(os.getenv("KPI_RUN_BASE_SCALE", "100"))


def parse_raw(kafka_df):
    """Kafka value (JSON) -> kolonlar + sim_time'dan uretilen olay zamani."""
    return (kafka_df
            .select(F.from_json(F.col("value").cast("string"), RAW_SCHEMA).alias("m"))
            .select("m.*")
            .where(F.col("tls_id").isNotNull() & F.col("sim_time").isNotNull())
            .withColumn("run_base", run_base_seconds(F.col("run_id")))
            .withColumn("event_time", F.timestamp_seconds(F.col("run_base") + F.col("sim_time"))))


def run_base_seconds(run_id):
    """run_id 'senaryo_s1_mod_1223154501' gibi bitiyorsa kosuya ozel taban (sn), bitmiyorsa 0."""
    stamp = F.regexp_extract(run_id, r"_(\d{10})$", 1)
    start = F.unix_timestamp(F.concat(F.year(F.current_date()).cast("string"), stamp), "yyyyMMddHHmmss")
    return F.when(stamp != "", start * F.lit(RUN_BASE_SCALE)).otherwise(F.lit(0)).cast("long")


def compute_kpi(raw_df, window=WINDOW, slide=SLIDE):
    """Kavsak basina kayan pencere ortalamalari. window_start/end sim saniyesi olarak doner."""
    return (raw_df
            .groupBy(F.col("run_id"), F.col("tls_id"), F.col("run_base"),
                     F.window("event_time", window, slide).alias("w"))
            .agg(F.avg("queue_len").alias("avg_queue"),
                 F.avg(F.coalesce("queue_main", F.lit(0))).alias("avg_queue_main"),
                 F.avg(F.coalesce("queue_side", F.lit(0))).alias("avg_queue_side"),
                 F.count(F.lit(1)).alias("msg_count"),
                 F.avg("waiting_time_s").alias("avg_wait_s"),
                 F.avg("mean_speed_ms").alias("avg_speed_ms"),
                 F.avg("occupancy_pct").alias("avg_occupancy_pct"),
                 F.max("wall_ts_ms").alias("max_src_wall_ts_ms"))
            # pencere sinirlarini tekrar sim saniyesine cevir
            .withColumn("window_start", F.col("w.start").cast("double") - F.col("run_base"))
            .withColumn("window_end", F.col("w.end").cast("double") - F.col("run_base"))
            # simulasyon basindaki yarim pencereleri (negatif baslangic) at
            .where(F.col("window_start") >= 0)
            .select("run_id", "tls_id", "window_start", "window_end",
                    F.round("avg_queue", 3).alias("avg_queue"),
                    F.round("avg_queue_main", 3).alias("avg_queue_main"),
                    F.round("avg_queue_side", 3).alias("avg_queue_side"),
                    F.round("avg_wait_s", 3).alias("avg_wait_s"),
                    F.round("avg_speed_ms", 3).alias("avg_speed_ms"),
                    F.round("avg_occupancy_pct", 3).alias("avg_occupancy_pct"),
                    "msg_count", "max_src_wall_ts_ms"))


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
