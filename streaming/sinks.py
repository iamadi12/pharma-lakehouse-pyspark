"""Incremental upsert of each micro-batch into the silver table, then refresh gold.

With Delta Lake the upsert is an atomic MERGE; without Delta (local Parquet mode)
it rewrites the table with the same newest-event-wins rule, so tests can run anywhere.
"""
import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from streaming.events import BUSINESS_KEY, latest_per_key

SILVER_COLS = ["event_id", "hcp_id", "zip", "zip3", "brand", "week_start", "month",
               "trx", "nrx", "event_ts", "_ingested_at"]


def _exists(spark: SparkSession, path: str, fmt: str) -> bool:
    if fmt == "delta":
        from delta.tables import DeltaTable
        return DeltaTable.isDeltaTable(spark, path)
    return os.path.isdir(path) and any(f.endswith(".parquet") for f in os.listdir(path))


def upsert_silver(batch: DataFrame, path: str, fmt: str) -> None:
    """Merge one micro-batch into silver on the business key; a row is only
    replaced by a strictly newer event, so late-arriving old events are ignored."""
    spark = batch.sparkSession
    batch = latest_per_key(batch.select(*SILVER_COLS))
    if not _exists(spark, path, fmt):
        batch.write.format(fmt).mode("overwrite").save(path)
        return
    if fmt == "delta":
        from delta.tables import DeltaTable
        cond = " AND ".join(f"t.{k} = s.{k}" for k in BUSINESS_KEY)
        (DeltaTable.forPath(spark, path).alias("t")
         .merge(batch.alias("s"), cond)
         .whenMatchedUpdateAll(condition="s.event_ts > t.event_ts")
         .whenNotMatchedInsertAll()
         .execute())
    else:
        current = spark.read.parquet(path)
        merged = latest_per_key(current.unionByName(batch)).localCheckpoint()
        merged.write.mode("overwrite").parquet(path)


def refresh_gold(spark: SparkSession, silver_path: str, gold_path: str, fmt: str) -> DataFrame:
    """Recompute the TRx KPI from silver so gold always matches the latest corrections."""
    gold = (spark.read.format(fmt).load(silver_path)
            .groupBy("brand", "zip3", "month")
            .agg(F.sum("trx").alias("trx"), F.sum("nrx").alias("nrx")))
    gold.write.format(fmt).mode("overwrite").save(gold_path)
    return gold
