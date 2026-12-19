"""Schema and transformations for the real-time Rx event stream.

Each event is one JSON message: a weekly prescription count for one HCP and brand.
A later event with the same business key (hcp_id, brand, week_start) is a correction
and replaces the earlier value; a resent event (same event_id) is a duplicate.
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

EVENT_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("hcp_id", StringType()),
    StructField("zip", StringType()),
    StructField("brand", StringType()),
    StructField("week_start", StringType()),
    StructField("trx", IntegerType()),
    StructField("nrx", IntegerType()),
    StructField("event_ts", StringType()),
])

BUSINESS_KEY = ["hcp_id", "brand", "week_start"]


def parse_events(raw: DataFrame, value_col: str = "value") -> DataFrame:
    """Turn raw messages (a string/binary JSON column) into typed columns.
    Messages that are not valid JSON end up with a null event_id."""
    return (raw.select(F.from_json(F.col(value_col).cast("string"), EVENT_SCHEMA).alias("e"),
                       F.current_timestamp().alias("_ingested_at"))
            .select("e.*", "_ingested_at")
            .withColumn("event_ts", F.to_timestamp("event_ts")))


def clean_events(events: DataFrame) -> DataFrame:
    """Silver rules: drop malformed rows and negative counts, type the date,
    and standardise to ZIP3 and month grain."""
    return (events
            .filter(F.col("event_id").isNotNull() & F.col("event_ts").isNotNull())
            .filter((F.col("trx") >= 0) & (F.col("nrx") >= 0) & (F.col("nrx") <= F.col("trx")))
            .withColumn("week_start", F.to_date("week_start"))
            .filter(F.col("week_start").isNotNull())
            .withColumn("zip3", F.substring("zip", 1, 3))
            .withColumn("month", F.date_format("week_start", "yyyy-MM")))


def dedupe_stream(events: DataFrame, watermark: str = "2 days") -> DataFrame:
    """Drop resent messages (same event_id) while keeping streaming state bounded:
    state for an event_id is kept only until the watermark passes it."""
    return (events.withWatermark("event_ts", watermark)
            .dropDuplicatesWithinWatermark(["event_id"]))


def latest_per_key(df: DataFrame) -> DataFrame:
    """Keep the newest event per business key (corrections win, late older events lose)."""
    from pyspark.sql.window import Window
    w = Window.partitionBy(*BUSINESS_KEY).orderBy(F.col("event_ts").desc(),
                                                 F.col("event_id").desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
