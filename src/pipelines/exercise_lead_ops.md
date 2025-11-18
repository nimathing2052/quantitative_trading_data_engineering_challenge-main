# Operations Runbook

## Common Incidents & Playbooks

### 1. Missing Data / No Rows Ingested

**Symptoms**: 
- `traffic_light_raw` has no new rows for past hour
- Alert: "Data freshness threshold exceeded"

**Diagnosis**:
```sql
-- Check last ingestion timestamp
SELECT MAX(ts_utc) as last_ts, 
       TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(ts_utc), MINUTE) as lag_minutes
FROM traffic_light_raw
WHERE source = 'api_live';

-- Check Airflow task status
SELECT dag_id, task_id, state, execution_date
FROM airflow.task_instance
WHERE dag_id = 'traffic_light_pipeline'
ORDER BY execution_date DESC LIMIT 10;
```

**Resolution**:
1. Check API endpoint availability: `curl https://ds.netztransparenz.de/api/v1/data/TrafficLight`
2. Verify API credentials not expired
3. Check GCS landing zone for files: `gsutil ls gs://bucket/traffic_light/raw/{date}/{hour}/`
4. If files exist but not loaded → rerun `load_raw` task
5. If no files → check API rate limits, rerun `ingest_api` task
6. **Backfill**: `airflow tasks run traffic_light_pipeline ingest_api {execution_date}`

**Prevention**: 
- API health check every 5 minutes
- Airflow SLA: fail if task not complete within 10 minutes

---

### 2. Data Lag / Delayed Ingestion

**Symptoms**:
- `scraped_at_utc - ts_utc` > 5 minutes (SLO: P95 ≤ 2 min)
- Alert: "P95 delay exceeded threshold"

**Diagnosis**:
```sql
-- Check delay percentiles
SELECT 
  DATE(ts_utc) as day,
  APPROX_QUANTILES(TIMESTAMP_DIFF(scraped_at_utc, ts_utc, SECOND), 100)[OFFSET(95)] as p95_delay_sec,
  APPROX_QUANTILES(TIMESTAMP_DIFF(scraped_at_utc, ts_utc, SECOND), 100)[OFFSET(99)] as p99_delay_sec
FROM traffic_light_raw
WHERE ts_utc >= CURRENT_TIMESTAMP() - INTERVAL 24 HOUR
GROUP BY day
ORDER BY day DESC;
```

**Resolution**:
1. **Network Issues**: Check API response times, CDN latency
2. **Resource Contention**: Check BigQuery slot usage, increase reservation if needed
3. **Queue Backlog**: Check Airflow task queue depth, scale workers if needed
4. **If systemic**: Increase ingestion frequency (every 30s instead of 1min) or add parallel workers

**Prevention**:
- Monitor P95 delay metric in dashboard
- Alert if > 3 minutes for 3 consecutive batches

---

### 3. Schema Errors / Validation Failures

**Symptoms**:
- Airflow task `validate` fails
- Error: "PanderaSchemaError: Column 'signal' contains invalid values"

**Diagnosis**:
```sql
-- Find rows with invalid signals
SELECT signal, COUNT(*) as cnt
FROM raw.traffic_light_raw
WHERE signal NOT IN ('RED_POS', 'YELLOW_POS', 'GREEN_POS', 'BLUE', 'GREEN_NEG', 'YELLOW_NEG', 'RED_NEG')
GROUP BY signal;

-- Check NULL rates
SELECT 
  COUNTIF(ts_utc IS NULL) / COUNT(*) as null_ts_rate,
  COUNTIF(signal IS NULL) / COUNT(*) as null_signal_rate
FROM raw.traffic_light_raw
WHERE DATE(ts_utc) = CURRENT_DATE();
```

**Resolution**:
1. **Temporary**: Quarantine invalid rows to `traffic_light_raw_rejected`, continue processing valid rows
2. **Root Cause**: 
   - API schema changed? → Update Pandera schema, deploy new version
   - Data corruption? → Contact data provider
3. **Fix**: Update validation rules, backfill corrected data
4. **Alert**: Notify data engineering team for schema drift

**Prevention**:
- Version control Pandera schemas in git
- Schema registry alerts on drift
- Test schema changes in staging before production

---

### 4. Backfill Conflicts

**Symptoms**:
- Airflow task fails: "Table lock timeout" or "Concurrent modification"

**Diagnosis**:
```sql
-- Check active backfill runs
SELECT dag_id, execution_date, state, start_date
FROM airflow.dag_run
WHERE dag_id LIKE '%backfill%'
  AND state = 'running'
ORDER BY start_date DESC;
```

**Resolution**:
1. **Stop conflicting backfills**: `airflow dags pause {dag_id}`
2. **Wait for current backfill to complete** (check progress in Airflow UI)
3. **Restart backfill** with non-overlapping date ranges
4. **Use Airflow pools**: Limit concurrent backfill DAGs to 1

**Prevention**:
- Backfill DAG uses `max_active_runs=1` in DAG config
- Use Airflow pools: `backfill_pool` with 1 slot

---

## Late-Data & Backfill Policy

### Late Data Handling

**Definition**: Data arriving > 2 hours after `ts_utc` (e.g., API replay, corrections)

**Policy**:
1. **0-24 hours late**: Auto-ingest via normal pipeline (idempotent MERGE handles duplicates)
2. **24+ hours late**: Require manual backfill flag
3. **Backfill Command**: 
   ```bash
   airflow tasks run traffic_light_pipeline ingest_api {execution_date} \
     --conf '{"backfill": true, "start": "2025-07-01", "end": "2025-07-07"}'
   ```

### Backfill Procedures

**Weekly Backfill** (e.g., fix data quality issues):
1. Pause affected DAGs
2. Delete data in window: `DELETE FROM traffic_light_raw WHERE DATE(ts_utc) BETWEEN '2025-07-01' AND '2025-07-07'`
3. Run backfill DAG with `--backfill` flag
4. Verify row counts match expected
5. Resume DAGs

**Emergency Backfill** (data corruption):
1. Assess scope: identify corrupted rows
2. Restore from GCS backup (immutable landing zone)
3. Re-run transformation pipelines
4. Validate data quality (run CI checks)

---

## SLOs & Alerting

### Service Level Objectives

| Metric | Target | Alert Threshold |
|--------|--------|-----------------|
| Traffic Light P95 Delay | ≤ 2 minutes | > 3 minutes for 3 batches |
| Trades Enrichment Latency | ≤ 5 minutes/hour | > 10 minutes |
| Data Freshness | < 10 minutes lag | > 15 minutes |
| Availability | 99.9% uptime | < 99% over 24h |
| Data Quality | 0% validation failures | > 1% failure rate |

### Alert Channels

- **PagerDuty**: Critical (SLO breach, > 15 min lag)
- **Slack #data-alerts**: Warning (validation failures, minor lag)
- **Email**: Daily digest (metrics summary, anomalies)

---

## Monitoring Queries

### Data Freshness Check
```sql
SELECT 
  'traffic_light_raw' as table_name,
  MAX(ts_utc) as last_ts,
  TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(ts_utc), MINUTE) as lag_minutes
FROM raw.traffic_light_raw
UNION ALL
SELECT 
  'trades_enriched',
  MAX(execution_time__utc_),
  TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(execution_time__utc_), MINUTE)
FROM core.trades_enriched;
```

### Volume Anomaly Detection
```sql
SELECT 
  DATE(ts_utc) as date,
  COUNT(*) as row_count,
  LAG(COUNT(*)) OVER (ORDER BY DATE(ts_utc)) as prev_count,
  COUNT(*) / LAG(COUNT(*)) OVER (ORDER BY DATE(ts_utc)) as ratio
FROM raw.traffic_light_raw
WHERE ts_utc >= CURRENT_TIMESTAMP() - INTERVAL 7 DAY
GROUP BY date
HAVING ratio < 0.8 OR ratio > 1.2  -- Alert if < 80% or > 120% of previous
ORDER BY date DESC;
```

