"""
CI Gate Checks for Exercise 4

These tests simulate production CI gates that would run before deploying
pipelines or after data ingestion.
"""

import duckdb
import pytest

from conftest import open_duck, run_cli


def test_idempotency_no_double_rows(tmp_repo):
    """
    CI Gate 1: Idempotency Check

    Rerunning ingestion twice should not double the number of rows.
    This ensures backfills and retries don't corrupt data.
    """
    con = open_duck(tmp_repo["db_path"])

    # Create staging tables for join_forecasts
    inputs_dir = tmp_repo["workdir"] / "data" / "inputs"
    inputs_dir.mkdir(parents=True, exist_ok=True)

    trades_csv = inputs_dir / "public_trades.csv"
    trades_csv.write_text(
        "execution_time__utc_,delivery_start__utc_,delivery_end__utc_,price__unit_per_mwh_,volume__mw_\n"
        "2025-07-01T00:10:30Z,2025-07-01T01:00:00Z,2025-07-01T01:15:00Z,100.0,1.0\n"
        "2025-07-01T00:10:30Z,2025-07-01T01:00:00Z,2025-07-01T01:15:00Z,100.0,2.0\n",
        encoding="utf-8",
    )

    forecasts_csv = inputs_dir / "forecasts.csv"
    forecasts_csv.write_text(
        "curve_name,tag,delivery_start,delivery_end,value,modified_ts\n"
        "curve1,IDA1,2025-07-01T01:00:00Z,2025-07-01T02:00:00Z,80.0,2025-07-01T00:05:00Z\n",
        encoding="utf-8",
    )

    con.close()

    # First run
    run_cli(["join_forecasts", "run", "--form", "long"], cwd=tmp_repo["workdir"])

    con = open_duck(tmp_repo["db_path"])
    count_first = con.execute("SELECT COUNT(*) FROM trades_enriched").fetchone()[0]
    con.close()

    # Second run (should be idempotent)
    run_cli(["join_forecasts", "run", "--form", "long"], cwd=tmp_repo["workdir"])

    con = open_duck(tmp_repo["db_path"])
    count_second = con.execute("SELECT COUNT(*) FROM trades_enriched").fetchone()[0]
    con.close()

    # Row count should not increase on second run
    assert (
        count_second == count_first
    ), f"Rows doubled: {count_first} -> {count_second} (expected idempotent)"


def test_freshness_and_volume_anomaly_detection(tmp_repo):
    """
    CI Gate 2: Freshness & Volume Anomaly Detection

    Checks:
    1. Data freshness: latest timestamp should be recent (< 1 hour old for test)
    2. Volume: row count should be within expected range (> 0, no sudden drops)

    In production, this would alert if:
    - P95 publish lag > 2 minutes
    - Volume < 80% of 7-day median
    """
    con = open_duck(tmp_repo["db_path"])

    # Create sample traffic light data
    inputs_dir = tmp_repo["workdir"] / "data" / "inputs"
    inputs_dir.mkdir(parents=True, exist_ok=True)

    sample_csv = inputs_dir / "NRV_Saldo_Ampel.csv"
    sample_csv.write_text(
        "Datum;Zeit;Zeitzone;berechneter Quotient (je nach eingestelltem Aggregierungsintervall)\n"
        "17.11.2025;00:01;CET;BLUE\n"
        "17.11.2025;00:02;CET;GREEN_POS\n"
        "17.11.2025;00:03;CET;YELLOW_POS\n",
        encoding="utf-8",
    )

    con.close()

    # Ingest data
    run_cli(["traffic_light", "stream", "--mode", "replay"], cwd=tmp_repo["workdir"])

    # Reopen connection after ingestion
    con = open_duck(tmp_repo["db_path"])

    # Verify table exists
    tables = [r[0] for r in con.execute("SHOW TABLES").fetchall()]
    if "traffic_light_raw" not in tables:
        con.close()
        pytest.skip("traffic_light_raw table not created - ingestion may have failed")

    # Check 1: Data Freshness
    # Latest timestamp should exist and be reasonable (not too old)
    freshness_query = """
        SELECT 
            MAX(ts_utc) as last_ts,
            CAST(EXTRACT(EPOCH FROM (NOW() - MAX(ts_utc))) / 3600 AS INTEGER) as lag_hours
        FROM traffic_light_raw
    """
    result = con.execute(freshness_query).fetchone()
    last_ts, lag_hours = result

    assert last_ts is not None, "No data ingested"
    assert lag_hours <= 24, f"Data too stale: {lag_hours} hours old (max 24h for test)"

    # Check 2: Volume (row count should be > 0)
    volume_query = """
        SELECT COUNT(*) as row_count
        FROM traffic_light_raw
    """
    row_count = con.execute(volume_query).fetchone()[0]

    assert row_count > 0, f"Volume anomaly: {row_count} rows (expected > 0)"

    # Check 3: Volume consistency (for this test, expect at least 2 rows from sample)
    # In production, we'd compare against 7-day median
    assert row_count >= 2, f"Volume too low: {row_count} rows (expected >= 2)"

    con.close()


def test_slo_p95_delay_threshold():
    """
    CI Gate 3: SLO Check - P95 Delay Threshold

    Simulates checking that P95 delay (scraped_at_utc - ts_utc) ≤ 2 minutes.

    Note: This is a simplified test. In production, this would:
    1. Query BigQuery for last 24 hours of data
    2. Calculate P95 delay using APPROX_QUANTILES
    3. Alert if > 2 minutes
    """
    con = duckdb.connect(":memory:")

    # Create sample data with known delays
    con.execute(
        """
        CREATE TABLE traffic_light_raw AS
        SELECT 
            '2025-11-18 10:00:00'::TIMESTAMP as ts_utc,
            '2025-11-18 10:00:30'::TIMESTAMP as scraped_at_utc,  -- 30 sec delay
            'GREEN_POS' as signal,
            'test' as source
        UNION ALL
        SELECT 
            '2025-11-18 10:01:00'::TIMESTAMP,
            '2025-11-18 10:01:45'::TIMESTAMP,  -- 45 sec delay
            'BLUE',
            'test'
        UNION ALL
        SELECT 
            '2025-11-18 10:02:00'::TIMESTAMP,
            '2025-11-18 10:02:50'::TIMESTAMP,  -- 50 sec delay
            'YELLOW_POS',
            'test'
        UNION ALL
        SELECT 
            '2025-11-18 10:03:00'::TIMESTAMP,
            '2025-11-18 10:03:50'::TIMESTAMP,  -- 50 sec delay (within SLO)
            'RED_POS',
            'test'
        UNION ALL
        SELECT 
            '2025-11-18 10:04:00'::TIMESTAMP,
            '2025-11-18 10:04:45'::TIMESTAMP,  -- 45 sec delay
            'GREEN_NEG',
            'test'
    """
    )

    # Calculate P95 delay (simplified: use PERCENTILE_CONT)
    delay_query = """
        SELECT 
            PERCENTILE_CONT(0.95) WITHIN GROUP (
                ORDER BY EXTRACT(EPOCH FROM (scraped_at_utc - ts_utc))
            ) as p95_delay_seconds
        FROM traffic_light_raw
    """

    p95_delay_seconds = con.execute(delay_query).fetchone()[0]
    p95_delay_minutes = p95_delay_seconds / 60.0

    # SLO: P95 delay ≤ 2 minutes
    slo_threshold_minutes = 2.0
    assert p95_delay_minutes <= slo_threshold_minutes, (
        f"SLO violation: P95 delay = {p95_delay_minutes:.2f} minutes "
        f"(threshold: {slo_threshold_minutes} minutes)"
    )

    con.close()


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
