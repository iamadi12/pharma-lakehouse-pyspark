# Pharma Commercial Lakehouse (PySpark + Delta Lake)

[![Open in GitHub Codespaces](https://github.com/codespaces/badge.svg)](https://codespaces.new/iamadi12/pharma-lakehouse-pyspark)

[![CI](https://github.com/iamadi12/pharma-lakehouse-pyspark/actions/workflows/ci.yml/badge.svg)](https://github.com/iamadi12/pharma-lakehouse-pyspark/actions/workflows/ci.yml)

A compact medallion pipeline that turns raw pharma commercial feeds — weekly prescriptions (TRx/NRx),
rep calls and an HCP master — into model-ready KPIs, with SCD Type 2 history, config-driven KPIs
and control-total audits.

```
 data/raw (CSV)          BRONZE                  SILVER                          GOLD
 ─────────────      ──────────────────     ─────────────────────────      ───────────────────────
 rx_weekly.csv  ──► raw + ingest meta  ──► typed, deduped, validated, ──► trx_by_zip3_month
 rep_calls.csv  ──► raw + ingest meta  ──► ZIP3 + month grain        ──► nrx_by_specialty_month
 hcp_master_*   ─────────────────────────► dim_hcp (SCD Type 2)      ──► calls_by_zip3_month
                                                                            ▲
                                                          kpi_config.json ──┘   (+ control-total audit)
```


## Run it in your browser (nothing to install)
Click **Open in GitHub Codespaces** above (or **Code → Codespaces → Create codespace**).
Dependencies install automatically; then run in the terminal:
```bash
python generate_data.py && python pipeline.py    # batch medallion pipeline
pytest -q                                          # 7 tests
docker compose up --build                          # Kafka -> Spark streaming -> Delta
```
When you're done, delete the codespace from github.com/codespaces to free your free-tier hours.

## What it demonstrates
- **Medallion architecture** – bronze keeps raw data with `_ingested_at` / `_source_file`;
  silver casts types, removes duplicates and invalid values, and standardises to ZIP3 and month
- **SCD Type 2** – two HCP master snapshots; changed specialties close the old row
  (`valid_to`, `is_current = false`) and open a new version, new HCPs are inserted
- **Metadata-driven KPIs** – each gold table is defined in `kpi_config.json`
  (source, measure, aggregation, grain, optional HCP attributes); a new KPI needs no code
- **Audit** – TRx control totals compared between silver and gold; rows dropped
  from bronze to silver are reported
- **Delta Lake or Parquet** – uses Delta when `delta-spark` is installed, otherwise Parquet

## Run it
Locally (Java 11/17 required):
```bash
pip install -r requirements.txt
python generate_data.py     # synthetic data -> data/raw/
python pipeline.py          # writes data/lake/{bronze,silver,gold}
```
On **Databricks Free Edition**: upload the repo, run `generate_data.py`, then `pipeline.py`
(or paste the functions into a notebook). Delta is built in.

## Add a KPI
```json
{
  "name": "nrx_by_specialty_month",
  "source": "rx",
  "measure": "nrx",
  "agg": "sum",
  "grain": ["brand", "specialty", "month"],
  "hcp_columns": ["specialty"]
}
```

## Real-time Rx events: Kafka → Spark Structured Streaming → Delta

The same lakehouse, fed by a live event stream instead of weekly files.

```
 producer.py ──► Kafka topic rx_events ──► Spark Structured Streaming
 (synthetic Rx                              │
  events incl.        ┌─────────────────────┴───────────────────────────┐
  duplicates,         ▼                                                 ▼
  corrections,     BRONZE (append every raw message)       SILVER  parse + validate
  late & bad          replayable, with offsets               → dedupe within a 2-day watermark
  records)                                                    → MERGE per micro-batch on
                                                                (hcp_id, brand, week_start),
                                                                newest event wins
                                                                       │
                                                                       ▼
                                                    GOLD  TRx/NRx by brand × ZIP3 × month
                                                          + silver-vs-gold control total
```

**What it demonstrates**
- **Kafka ingestion** with Spark Structured Streaming, checkpointed for exactly-once file output
- **Watermarked de-duplication** (`dropDuplicatesWithinWatermark`): resent messages are dropped
  while streaming state stays bounded
- **Incremental upserts**: each micro-batch is merged into silver with Delta `MERGE`;
  a row is replaced only by a strictly newer event, so late-arriving old events can't overwrite corrections
- **Data quality at the edge**: malformed JSON, negative counts and NRx > TRx are rejected before silver
- **Incremental batch mode**: `--once` uses `trigger(availableNow=True)` to process only new data
  and stop, so the same job can run on a schedule (Airflow / Lakeflow Jobs)
- **Docker Compose** stack (Kafka in KRaft mode + producer + Spark job) and a **pytest** suite run in
  **GitHub Actions** on every push

**Run with Docker** (Docker Desktop required):
```bash
docker compose up --build        # Kafka -> 1,000 events -> bronze/silver/gold in ./data/lake/stream
docker compose down
```

**Run without Kafka** (same job, JSON files as the source):
```bash
pip install -r requirements.txt
python -m streaming.producer --to-files data/stream_in --events 500
python -m streaming.stream_rx --source files --input data/stream_in --once
# add more events and run again: only the new files are processed
```

**Tests**
```bash
pip install -r requirements-dev.txt
pytest -q          # batch pipeline + streaming: parsing, dedup, upsert rules, end-to-end incremental run
```

## Ideas for extension
- Serve the gold layer to Snowflake (Spark Snowflake connector) or a Databricks SQL Warehouse
- Orchestrate the layers as Databricks Lakeflow Jobs or an Airflow DAG
- Deploy with Databricks Asset Bundles and run data-quality gates before each gold write

*All data is synthetic and generated by `generate_data.py`; brand names are made up.*
