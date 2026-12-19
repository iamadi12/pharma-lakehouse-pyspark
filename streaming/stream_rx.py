"""Spark Structured Streaming job: Kafka (or a folder of JSON files) -> bronze -> silver -> gold.

  bronze  every raw message appended as-is (replayable)
  silver  parsed, validated, de-duplicated within a watermark, then upserted per
          micro-batch on (hcp_id, brand, week_start) - newest event wins
  gold    TRx/NRx by brand, ZIP3 and month, refreshed after each micro-batch

Exactly-once file output comes from the checkpoint; re-running with --once
processes only new input (trigger availableNow), so the job also works as a
scheduled incremental batch.

Usage:
  python -m streaming.stream_rx --source kafka --kafka localhost:9092 --once
  python -m streaming.stream_rx --source files --input data/stream_in --once
"""
import argparse

from pyspark.sql import functions as F

from pipeline import get_spark
from streaming.events import clean_events, dedupe_stream, parse_events
from streaming.sinks import refresh_gold, upsert_silver

KAFKA_PKG = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"


def build_args(argv=None):
    p = argparse.ArgumentParser()
    p.add_argument("--source", choices=["kafka", "files"], default="kafka")
    p.add_argument("--kafka", default="localhost:9092")
    p.add_argument("--topic", default="rx_events")
    p.add_argument("--input", default="data/stream_in")
    p.add_argument("--lake", default="data/lake/stream")
    p.add_argument("--once", action="store_true", help="process available data, then stop")
    return p.parse_args(argv)


def run(argv=None) -> dict:
    a = build_args(argv)
    spark, fmt = get_spark("rx-stream", [KAFKA_PKG] if a.source == "kafka" else None)
    spark.sparkContext.setLogLevel("WARN")
    paths = {layer: f"{a.lake}/{layer}/rx_events" for layer in ("bronze", "silver", "gold")}
    chk = f"{a.lake}/_checkpoints"

    if a.source == "kafka":
        raw = (spark.readStream.format("kafka")
               .option("kafka.bootstrap.servers", a.kafka)
               .option("subscribe", a.topic)
               .option("startingOffsets", "earliest")
               .load()
               .select(F.col("value").cast("string").alias("value"),
                       "topic", "partition", "offset"))
    else:
        raw = spark.readStream.text(a.input).withColumn("topic", F.lit("files"))

    trigger = {"availableNow": True} if a.once else {"processingTime": "10 seconds"}

    bronze_q = (raw.withColumn("_ingested_at", F.current_timestamp())
                .writeStream.format(fmt).outputMode("append")
                .option("checkpointLocation", f"{chk}/bronze")
                .trigger(**trigger).start(paths["bronze"]))

    silver_stream = dedupe_stream(clean_events(parse_events(raw)))

    def process(batch, batch_id):
        if batch.isEmpty():
            return
        upsert_silver(batch, paths["silver"], fmt)
        refresh_gold(batch.sparkSession, paths["silver"], paths["gold"], fmt)

    silver_q = (silver_stream.writeStream.foreachBatch(process)
                .option("checkpointLocation", f"{chk}/silver")
                .trigger(**trigger).start())

    if a.once:
        bronze_q.awaitTermination()
        silver_q.awaitTermination()
        stats = {
            "format": fmt,
            "bronze_rows": spark.read.format(fmt).load(paths["bronze"]).count(),
            "silver_rows": spark.read.format(fmt).load(paths["silver"]).count(),
            "gold_trx": spark.read.format(fmt).load(paths["gold"])
                        .agg(F.sum("trx")).first()[0],
            "silver_trx": spark.read.format(fmt).load(paths["silver"])
                          .agg(F.sum("trx")).first()[0],
        }
        print(f"\nStorage format: {fmt}")
        print(f"bronze rows (raw messages): {stats['bronze_rows']}")
        print(f"silver rows (one per HCP/brand/week): {stats['silver_rows']}")
        print(f"TRx control totals  silver={stats['silver_trx']}  gold={stats['gold_trx']}  "
              f"{'PASS' if stats['silver_trx'] == stats['gold_trx'] else 'FAIL'}")
        return stats
    spark.streams.awaitAnyTermination()
    return {}


if __name__ == "__main__":
    run()
