# Production Pipeline Design: BigQuery + GCS + Airflow

## Overview

This document outlines the production architecture for two pipelines:
1. **Traffic Light Ingestion** (real-time balance signals)
2. **Trades & Forecasts Join** (as-of enrichment)

Both pipelines run on **BigQuery** (warehouse), **GCS** (object storage), orchestrated by **Airflow**.

---

## Data Model

### Layers: Raw → Staging → Core → Marts

```
GCS (Landing Zone)
  ├── traffic_light/raw/{date}/{hour}/*.json
  └── trades/raw/{date}/*.csv
  └── forecasts/raw/{date}/*.csv

BigQuery Raw Layer (Partitioned by date)
  ├── traffic_light_raw (PARTITION BY DATE(ts_utc))
  ├── trades_raw (PARTITION BY DATE(execution_time__utc_))
  └── forecasts_raw (PARTITION BY DATE(modified_ts))

BigQuery Core Layer (Partitioned + Clustered)
  ├── traffic_light_minute (PARTITION BY DATE(ts_utc), CLUSTER BY ts_utc)
  ├── traffic_light_metrics (PARTITION BY day_utc)
  ├── trades_base (PARTITION BY DATE(delivery_start__utc_), CLUSTER BY trade_sk)
  └── trades_enriched (PARTITION BY DATE(delivery_start__utc_), CLUSTER BY trade_sk, tag)

BigQuery Marts (Denormalized for BI)
  ├── traffic_light_daily_summary
  └── trades_enriched_wide
```

---

## Partitioning & Clustering

- **Partitioning**: All tables partitioned by date (ingestion date or delivery date)
- **Clustering**: 
  - `traffic_light_minute`: `ts_utc` (time-series queries)
  - `trades_enriched`: `trade_sk, tag` (join lookups)
- **Benefits**: Reduces scan costs, improves query performance (5-10x faster)

---

## Ingestion & Idempotency

### Idempotency Strategy

1. **Staging Step**: Write to temporary tables with `CREATE OR REPLACE TABLE`
2. **Deduplication**: Use `MERGE` statements with primary keys (`ts_utc`, `source` for traffic light; `trade_sk` for trades)
3. **Backfill Safety**: `DELETE ... WHERE date BETWEEN start AND end` before re-insertion

**Example MERGE**:
```sql
MERGE traffic_light_raw AS target
USING stg_traffic_light AS source
ON target.ts_utc = source.ts_utc AND target.source = source.source
WHEN NOT MATCHED THEN INSERT ...
```

### Ingestion Flow

1. **Landing**: API/CSV → GCS (append-only, immutable)
2. **Staging**: GCS → BigQuery raw tables (hourly batch)
3. **Transformation**: SQL transforms in BigQuery (scheduled DAGs)
4. **Validation**: Pandera contracts before writing to core tables

---

## Data Contracts & Schema Evolution

### Pandera Contracts

- **Input Validation**: Raw → Staging (columns, types, ranges)
- **Output Validation**: Staging → Core (business rules, referential integrity)
- **Schema Registry**: Store schemas in GCS, version with `schema_v1`, `schema_v2`

**Example**:
```python
traffic_light_schema = pa.DataFrameSchema({
    "ts_utc": pa.Column(datetime64ns, nullable=False),
    "signal": pa.Column(str, checks=pa.Check.isin(["RED_POS", "GREEN_POS", ...])),
    "scraped_at_utc": pa.Column(datetime64ns, nullable=False),
})
```

### Schema Evolution

- **Additive Changes**: Add nullable columns (backward compatible)
- **Breaking Changes**: Create new table version (`traffic_light_raw_v2`), migrate via ETL
- **CI/CD**: Schema validation in pre-commit hooks, unit tests enforce contracts

---

## Observability & SLOs

### SLOs

- **Traffic Light**: P95 publish lag ≤ 2 minutes (ingestion delay)
- **Trades Enrichment**: P99 completion time ≤ 5 minutes per hour batch
- **Availability**: 99.9% uptime (allows ~43 min/month downtime)

### Monitoring

- **Data Freshness**: Alert if `MAX(ts_utc) < NOW() - 10 minutes` for traffic_light_raw
- **Volume Anomalies**: Alert if hourly row count < 80% of 7-day median
- **Quality Checks**: Alert on Pandera validation failures, NULL rate spikes

### Tools

- **Airflow**: Task logs, DAG run status, SLA misses
- **BigQuery**: Query logs, slot usage, cost metrics
- **DataDog/Grafana**: Custom dashboards (freshness, volume, error rates)

---

## Cost & Performance

### Cost Optimization

- **Partition Pruning**: Queries filter by date → scan only relevant partitions
- **Clustering**: Reduces I/O for range queries (50-90% cost reduction)
- **Incremental Processing**: Process only new/changed data (not full scans)
- **Slot Reservation**: Use flat-rate billing for predictable costs

### Performance

- **Traffic Light**: < 30 seconds per hour batch (500k rows/hour)
- **Trades Join**: < 5 minutes per hour batch (250k trades + 500k forecasts)
- **Query Optimization**: Use `CREATE TABLE AS SELECT` (faster than INSERT), batch MERGEs

---

## Risks & Tradeoffs

### Risks

1. **API Rate Limits**: Netztransparenz API (1 req/sec) → buffer requests, use exponential backoff
2. **Schema Changes**: Source schema drift → validation catches, alerting notifies
3. **Backfill Conflicts**: Concurrent backfills → Airflow concurrency limits, lock tables
4. **Cost Overruns**: Unbounded queries → cost alerts, query timeout limits

### Tradeoffs

- **Batch Size**: Larger batches = fewer DAG runs, but higher latency (chose: hourly)
- **Clustering**: More clusters = better query performance, but slower writes (chose: 2-3 keys max)
- **Materialization**: Pre-compute marts = faster BI queries, but higher storage cost (chose: daily refresh)

---

## Airflow DAG Pseudocode

```python
from airflow import DAG
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator

default_args = {
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

dag = DAG(
    "traffic_light_pipeline",
    schedule="0 * * * *",  # Hourly
    catchup=False,
)

# Task 1: Ingest from API to GCS
ingest_api = PythonOperator(
    task_id="ingest_api",
    python_callable=fetch_traffic_light_api,
    op_kwargs={"output_path": "gs://bucket/traffic_light/raw/{ds}/{hour}/"},
)

# Task 2: Load GCS → BigQuery raw
load_raw = BigQueryInsertJobOperator(
    task_id="load_raw",
    configuration={
        "load": {
            "sourceUris": "gs://bucket/traffic_light/raw/{ds}/{hour}/*",
            "destinationTable": {"datasetId": "raw", "tableId": "traffic_light_raw"},
            "writeDisposition": "WRITE_APPEND",
            "sourceFormat": "JSON",
        }
    },
)

# Task 3: Transform raw → core
transform = BigQueryInsertJobOperator(
    task_id="transform",
    sql="sql/transform_traffic_light.sql",
)

# Task 4: Validate with Pandera
validate = PythonOperator(
    task_id="validate",
    python_callable=validate_traffic_light_schema,
)

ingest_api >> load_raw >> transform >> validate
```

