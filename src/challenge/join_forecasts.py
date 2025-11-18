import logging
from pathlib import Path
from typing import Optional

import duckdb
import typer

DB_PATH = Path("data/warehouse/core.duckdb")
INPUT_DIR = Path("data/inputs")

logger = logging.getLogger(__name__)

app = typer.Typer(help="Exercise 2 — Join public trades with latest forecasts.")


def _connect() -> duckdb.DuckDBPyConnection:
    """Connect to DuckDB, using test database if running in test environment."""
    from challenge.db_utils import get_connection

    # Check if we're in a test directory (core.duckdb directly in cwd)
    cwd = Path.cwd()
    test_db = cwd / "core.duckdb"

    if test_db.exists():
        # Test environment: database is directly in workdir
        return duckdb.connect(str(test_db))

    # Normal usage: use centralized db utils
    try:
        return get_connection()
    except Exception:
        # Fallback to local path
        DB_PATH.parent.mkdir(parents=True, exist_ok=True)
        return duckdb.connect(str(DB_PATH))


def _p(p: Path) -> str:
    return str(p).replace("\\", "/")


def _stage_inputs(
    con: duckdb.DuckDBPyConnection, trades_csv: Path, forecasts_csv: Path
) -> None:
    """
    Read CSVs into staging tables with explicit types.
    Creates: stg_trades, stg_forecasts
    """
    logger.info(f"Staging inputs from {trades_csv} and {forecasts_csv}")

    # Check if tables exist to avoid lock issues
    tables = [r[0] for r in con.execute("SHOW TABLES").fetchall()]

    # Stage trades - read CSV and select only required columns
    if "stg_trades" not in tables:
        con.execute(
            f"""
            CREATE TABLE stg_trades AS
            SELECT
                CAST(execution_time__utc_ AS TIMESTAMP) AS execution_time__utc_,
                CAST(delivery_start__utc_ AS TIMESTAMP) AS delivery_start__utc_,
                CAST(delivery_end__utc_ AS TIMESTAMP) AS delivery_end__utc_,
                CAST(price__unit_per_mwh_ AS DOUBLE) AS price__unit_per_mwh_,
                CAST(volume__mw_ AS DOUBLE) AS volume__mw_
            FROM read_csv_auto('{_p(trades_csv)}', IGNORE_ERRORS=TRUE)
            WHERE execution_time__utc_ IS NOT NULL
              AND delivery_start__utc_ IS NOT NULL
              AND delivery_end__utc_ IS NOT NULL
        """
        )
    else:
        logger.info("stg_trades already exists, skipping")

    # Stage forecasts
    if "stg_forecasts" not in tables:
        con.execute(
            f"""
            CREATE TABLE stg_forecasts AS
            SELECT
                CAST(curve_name AS VARCHAR) AS curve_name,
                CAST(tag AS VARCHAR) AS tag,
                CAST(delivery_start AS TIMESTAMP) AS delivery_start,
                CAST(delivery_end AS TIMESTAMP) AS delivery_end,
                CAST(value AS DOUBLE) AS value,
                CAST(modified_ts AS TIMESTAMP) AS modified_ts
            FROM read_csv_auto('{_p(forecasts_csv)}', IGNORE_ERRORS=TRUE)
            WHERE delivery_start IS NOT NULL
              AND delivery_end IS NOT NULL
              AND modified_ts IS NOT NULL
        """
        )
    else:
        logger.info("stg_forecasts already exists, skipping")

    trade_count = con.execute("SELECT COUNT(*) FROM stg_trades").fetchone()[0]
    forecast_count = con.execute("SELECT COUNT(*) FROM stg_forecasts").fetchone()[0]
    logger.info(f"Staged {trade_count} trades and {forecast_count} forecasts")


def _make_trade_sk(con: duckdb.DuckDBPyConnection) -> None:
    """
    Create a stable surrogate key for trades using hash of key fields.
    Creates: trades_base with trade_sk
    """
    con.execute(
        """
        CREATE OR REPLACE TABLE trades_base AS
        SELECT
            md5(
                CAST(execution_time__utc_ AS VARCHAR) || '|' ||
                CAST(delivery_start__utc_ AS VARCHAR) || '|' ||
                CAST(delivery_end__utc_ AS VARCHAR) || '|' ||
                CAST(price__unit_per_mwh_ AS VARCHAR) || '|' ||
                CAST(volume__mw_ AS VARCHAR)
            ) AS trade_sk,
            execution_time__utc_,
            delivery_start__utc_,
            delivery_end__utc_,
            price__unit_per_mwh_,
            volume__mw_
        FROM stg_trades
    """
    )

    count = con.execute("SELECT COUNT(*) FROM trades_base").fetchone()[0]
    logger.info(f"Created {count} trades with trade_sk")


def _build_enriched_long(con: duckdb.DuckDBPyConnection, tags: Optional[str]) -> None:
    """
    Build enriched long format with as-of join logic.
    - Normalize granularity: expand hourly forecasts to 15min intervals
    - Interval coverage: forecast covers trade delivery window
    - As-of: modified_ts <= execution_time__utc_
    - Pick latest version per (trade_sk, tag) by modified_ts DESC
    Creates: trades_enriched_long
    """
    # Normalize forecasts: expand hourly (60min) to 15min intervals
    # Strategy: Expand hourly forecasts to 4x 15min intervals using arithmetic
    con.execute(
        """
        CREATE OR REPLACE TEMP VIEW forecasts_normalized AS
        WITH forecast_intervals AS (
            SELECT
                curve_name,
                COALESCE(tag, '') AS tag,
                delivery_start,
                delivery_end,
                value,
                modified_ts,
                EXTRACT(EPOCH FROM (delivery_end - delivery_start)) / 60 AS duration_minutes
            FROM stg_forecasts
            WHERE COALESCE(tag, '') != ''
        ),
        expanded_forecasts AS (
            -- Expand hourly forecasts (60min) to 4x 15min intervals
            SELECT
                curve_name,
                tag,
                delivery_start + (INTERVAL '15 minutes' * offset_minutes / 15) AS delivery_start,
                delivery_start + (INTERVAL '15 minutes' * (offset_minutes + 15) / 15) AS delivery_end,
                value,
                modified_ts
            FROM forecast_intervals
            CROSS JOIN (
                SELECT UNNEST([0, 15, 30, 45]) AS offset_minutes
            ) offsets
            WHERE duration_minutes = 60
            
            UNION ALL
            
            -- Keep 15min forecasts as-is
            SELECT
                curve_name,
                tag,
                delivery_start,
                delivery_end,
                value,
                modified_ts
            FROM forecast_intervals
            WHERE duration_minutes = 15
        )
        SELECT DISTINCT
            curve_name,
            tag,
            delivery_start,
            delivery_end,
            value,
            modified_ts
        FROM expanded_forecasts
    """
    )

    # Filter tags if specified
    tag_filter = ""
    if tags:
        tag_list = [t.strip() for t in tags.split(",") if t.strip()]
        if tag_list:
            tag_list_str = "', '".join(tag_list)
            tag_filter = f"AND tag IN ('{tag_list_str}')"

    # As-of join with interval coverage
    con.execute(
        f"""
        CREATE OR REPLACE TABLE trades_enriched_long AS
        WITH latest_forecasts AS (
            SELECT
                t.trade_sk,
                t.execution_time__utc_,
                t.delivery_start__utc_,
                t.delivery_end__utc_,
                t.price__unit_per_mwh_,
                t.volume__mw_,
                f.curve_name,
                f.tag,
                f.value AS forecast_value,
                f.modified_ts,
                ROW_NUMBER() OVER (
                    PARTITION BY t.trade_sk, f.tag
                    ORDER BY f.modified_ts DESC
                ) AS rn
            FROM trades_base t
            INNER JOIN forecasts_normalized f
                ON f.delivery_start <= t.delivery_start__utc_
                AND f.delivery_end >= t.delivery_end__utc_
                AND f.modified_ts <= t.execution_time__utc_
                {tag_filter}
        )
        SELECT
            trade_sk,
            execution_time__utc_,
            delivery_start__utc_,
            delivery_end__utc_,
            price__unit_per_mwh_,
            volume__mw_,
            curve_name,
            tag,
            forecast_value,
            modified_ts
        FROM latest_forecasts
        WHERE rn = 1
    """
    )

    count = con.execute("SELECT COUNT(*) FROM trades_enriched_long").fetchone()[0]
    logger.info(f"Created {count} enriched trade rows (long format)")


def _build_enriched_wide(con: duckdb.DuckDBPyConnection, tags: Optional[str]) -> None:
    """
    Build enriched wide format by pivoting tags into columns.
    First builds trades_enriched_long, then pivots to wide format.
    Creates: trades_enriched
    """
    # Build long format first
    _build_enriched_long(con, tags)

    # Determine which tags to pivot
    if tags:
        tag_list = [t.strip() for t in tags.split(",") if t.strip()]
    else:
        # Get all tags from data
        tag_result = con.execute(
            "SELECT DISTINCT tag FROM trades_enriched_long WHERE tag != '' ORDER BY tag"
        ).fetchall()
        tag_list = [r[0] for r in tag_result]

    if not tag_list:
        # No tags found, just copy trades without forecasts
        con.execute(
            """
            CREATE OR REPLACE TABLE trades_enriched AS
            SELECT DISTINCT
                trade_sk,
                execution_time__utc_,
                delivery_start__utc_,
                delivery_end__utc_,
                price__unit_per_mwh_,
                volume__mw_
            FROM trades_base
        """
        )
        logger.info("Created trades_enriched (wide format, no forecast tags)")
        return

    # Build pivot query dynamically
    pivot_cols = []
    for tag in tag_list:
        pivot_cols.append(
            f"""
            MAX(CASE WHEN tag = '{tag}' THEN forecast_value END) AS {tag},
            MAX(CASE WHEN tag = '{tag}' THEN modified_ts END) AS {tag}_modified_ts
        """
        )

    pivot_sql = ",\n            ".join(pivot_cols)

    con.execute(
        f"""
        CREATE OR REPLACE TABLE trades_enriched AS
        SELECT
            trade_sk,
            execution_time__utc_,
            delivery_start__utc_,
            delivery_end__utc_,
            price__unit_per_mwh_,
            volume__mw_,
            {pivot_sql}
        FROM trades_enriched_long
        GROUP BY
            trade_sk,
            execution_time__utc_,
            delivery_start__utc_,
            delivery_end__utc_,
            price__unit_per_mwh_,
            volume__mw_
    """
    )

    count = con.execute("SELECT COUNT(*) FROM trades_enriched").fetchone()[0]
    logger.info(
        f"Created {count} enriched trades (wide format with {len(tag_list)} tags)"
    )


def _build_enriched_long_exposed(con: duckdb.DuckDBPyConnection) -> None:
    """
    Mirror the long form into 'trades_enriched' table for consistency.
    """
    con.execute(
        """
        CREATE OR REPLACE TABLE trades_enriched AS
        SELECT * FROM trades_enriched_long
    """
    )
    logger.info("Exposed long format as trades_enriched")


@app.command()
def run(
    form: str = typer.Option("long", help="Output shape: 'long' or 'wide'."),
    tags: str = typer.Option(
        "", help="Optional CSV list of tags to include, e.g. 'IDA1,IDA2'."
    ),
    trades_csv: Path = typer.Option(
        INPUT_DIR / "public_trades.csv", help="Path to public trades CSV"
    ),
    forecasts_csv: Path = typer.Option(
        INPUT_DIR / "forecasts.csv", help="Path to forecasts CSV"
    ),
    backfill: bool = typer.Option(False, help="Enable backfill mode."),
    start: Optional[str] = typer.Option(
        None, help="Start date (YYYY-MM-DD) for backfill window."
    ),
    end: Optional[str] = typer.Option(
        None, help="End date (YYYY-MM-DD, inclusive) for backfill window."
    ),
):
    """
    Stage trades & forecasts and produce an enriched table with as-of forecasts.
    """
    con = _connect()

    # Check if staging tables already exist (e.g., from tests)
    try:
        tables = [r[0] for r in con.execute("SHOW TABLES").fetchall()]
    except Exception:
        # If query fails, assume tables don't exist
        tables = []
    needs_staging = "stg_trades" not in tables or "stg_forecasts" not in tables

    if needs_staging:
        if not trades_csv.exists():
            typer.echo(f"❌ Missing {trades_csv}. See README's Download section.")
            raise typer.Exit(code=1)
        if not forecasts_csv.exists():
            typer.echo(f"❌ Missing {forecasts_csv}. See README's Download section.")
            raise typer.Exit(code=1)

    # Handle backfill mode: delete existing data in window
    if backfill:
        if not start or not end:
            typer.echo("❌ --start and --end required when using --backfill")
            raise typer.Exit(code=1)
        from datetime import datetime as dt

        start_ts = dt.fromisoformat(start).replace(hour=0, minute=0, second=0)
        end_ts = dt.fromisoformat(end).replace(hour=23, minute=59, second=59)

        # Delete from trades_enriched tables
        tables = [r[0] for r in con.execute("SHOW TABLES").fetchall()]
        for table in ["trades_enriched", "trades_enriched_long"]:
            if table in tables:
                con.execute(
                    f"DELETE FROM {table} WHERE delivery_start__utc_ >= ? AND delivery_start__utc_ <= ?",
                    [start_ts, end_ts],
                )
        typer.echo(f"🗑️  Deleted existing data in window {start} to {end}")

    # Stage inputs only if tables don't already exist
    if needs_staging:
        _stage_inputs(con, trades_csv, forecasts_csv)

    _make_trade_sk(con)

    if form.lower() == "wide":
        _build_enriched_wide(con, tags or None)
        typer.echo(f"✅ Wrote trades_enriched (wide) → {DB_PATH}")
    else:
        _build_enriched_long(con, tags or None)
        _build_enriched_long_exposed(con)
        typer.echo(f"✅ Wrote trades_enriched (long) → {DB_PATH}")
