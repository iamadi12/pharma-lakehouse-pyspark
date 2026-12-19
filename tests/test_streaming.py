import json
from datetime import datetime, timezone

from pyspark.sql import functions as F

from streaming.events import clean_events, latest_per_key, parse_events
from streaming.producer import make_events, write_files
from streaming.sinks import upsert_silver


def ev(event_id, trx, ts, hcp="H1", brand="A", week="2026-01-05", nrx=0):
    return json.dumps({"event_id": event_id, "hcp_id": hcp, "zip": "10001", "brand": brand,
                       "week_start": week, "trx": trx, "nrx": nrx, "event_ts": ts})


def to_df(spark, lines):
    return spark.createDataFrame([(l,) for l in lines], ["value"])


def test_parse_and_clean_reject_bad_records(spark):
    raw = to_df(spark, [ev("e1", 5, "2026-07-01T10:00:00Z"),
                        ev("e2", -4, "2026-07-01T10:01:00Z"),        # negative
                        ev("e3", 2, "2026-07-01T10:02:00Z", nrx=5),  # nrx > trx
                        "{not valid json"])
    out = clean_events(parse_events(raw)).collect()
    assert [r["event_id"] for r in out] == ["e1"]
    assert out[0]["zip3"] == "100" and out[0]["month"] == "2026-01"


def test_correction_wins_and_late_event_loses(spark):
    raw = to_df(spark, [ev("e1", 5, "2026-07-01T10:00:00Z"),
                        ev("e2", 8, "2026-07-01T11:00:00Z"),    # correction (newer)
                        ev("e3", 99, "2026-07-01T09:00:00Z")])  # late (older)
    out = latest_per_key(clean_events(parse_events(raw))).collect()
    assert len(out) == 1 and out[0]["trx"] == 8


def test_upsert_is_incremental_and_ignores_stale_updates(spark, tmp_path):
    path, fmt = str(tmp_path / "silver"), "parquet"
    batch = lambda lines: clean_events(parse_events(to_df(spark, lines)))
    upsert_silver(batch([ev("e1", 5, "2026-07-01T10:00:00Z"),
                         ev("e2", 3, "2026-07-01T10:00:00Z", hcp="H2")]), path, fmt)
    upsert_silver(batch([ev("e3", 7, "2026-07-01T12:00:00Z"),               # newer: update
                         ev("e4", 1, "2026-07-01T08:00:00Z", hcp="H2"),     # older: ignore
                         ev("e5", 4, "2026-07-01T12:00:00Z", hcp="H3")]), path, fmt)
    rows = {r["hcp_id"]: r["trx"] for r in spark.read.parquet(path).collect()}
    assert rows == {"H1": 7, "H2": 3, "H3": 4}


def test_stream_end_to_end_is_incremental(spark, tmp_path):
    from streaming.stream_rx import run
    inp, lake = str(tmp_path / "in"), str(tmp_path / "lake")
    write_files(make_events(300, seed=1), inp)
    first = run(["--source", "files", "--input", inp, "--lake", lake, "--once"])
    assert first["bronze_rows"] == 300
    assert first["silver_trx"] == first["gold_trx"]

    write_files(make_events(100, seed=2, start=datetime(2026, 7, 5, tzinfo=timezone.utc)), inp)
    second = run(["--source", "files", "--input", inp, "--lake", lake, "--once"])
    assert second["bronze_rows"] == 400                  # only the new 100 were appended
    assert second["silver_rows"] >= first["silver_rows"]
    assert second["silver_trx"] == second["gold_trx"]
    silver = spark.read.parquet(f"{lake}/silver/rx_events")
    dupes = silver.groupBy("hcp_id", "brand", "week_start").count().filter("count > 1")
    assert dupes.count() == 0                            # one row per business key
    assert silver.filter(F.col("trx") < 0).count() == 0
