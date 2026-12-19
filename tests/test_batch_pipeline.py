from pyspark.sql import functions as F

from pipeline import build_kpis, clean_rx, scd2


def test_clean_rx_drops_duplicates_and_negative_counts(spark):
    bronze = spark.createDataFrame(
        [("H1", "10001", "A", "2026-01-05", "5", "2"),
         ("H1", "10001", "A", "2026-01-05", "5", "2"),     # duplicate
         ("H2", "94105", "A", "2026-01-05", "-1", "0")],   # invalid
        ["hcp_id", "zip", "brand", "week_start", "trx", "nrx"])
    out = clean_rx(bronze).collect()
    assert len(out) == 1
    assert out[0]["zip3"] == "100" and out[0]["month"] == "2026-01"


def test_scd2_closes_changed_rows_and_inserts_new_ones(spark):
    s1 = spark.createDataFrame([("H1", "CARD", "10001"), ("H2", "ONC", "94105")],
                               ["hcp_id", "specialty", "zip"])
    s2 = spark.createDataFrame([("H1", "PCP", "10001"), ("H2", "ONC", "94105"),
                                ("H3", "NEURO", "60601")], ["hcp_id", "specialty", "zip"])
    dim = scd2(scd2(None, s1, "hcp_id", ["specialty", "zip"], "2026-01-01"),
               s2, "hcp_id", ["specialty", "zip"], "2026-04-01")
    h1 = {r["specialty"]: r for r in dim.filter("hcp_id = 'H1'").collect()}
    assert h1["CARD"]["is_current"] is False and str(h1["CARD"]["valid_to"]) == "2026-04-01"
    assert h1["PCP"]["is_current"] is True and h1["PCP"]["valid_to"] is None
    assert dim.filter("hcp_id = 'H2'").count() == 1            # unchanged: no new version
    assert dim.filter("hcp_id = 'H3' AND is_current").count() == 1


def test_config_driven_kpi_keeps_control_totals(spark):
    rx = spark.createDataFrame(
        [("H1", "A", "100", "2026-01", 3, 1), ("H2", "A", "100", "2026-01", 4, 2)],
        ["hcp_id", "brand", "zip3", "month", "trx", "nrx"])
    dim = spark.createDataFrame([("H1", "CARD", "10001", True), ("H2", "ONC", "10002", True)],
                                ["hcp_id", "specialty", "zip", "is_current"])
    cfg = {"kpis": [{"name": "trx", "source": "rx", "measure": "trx", "agg": "sum",
                     "grain": ["brand", "zip3", "month"]}]}
    gold = build_kpis({"rx": rx}, dim, cfg)["trx"]
    assert gold.agg(F.sum("trx")).first()[0] == 7
