"""
Database utilities for DuckDB connection and table management.
Provides centralized database access and schema initialization.
"""

import logging
from pathlib import Path
from typing import Optional

import duckdb

logger = logging.getLogger(__name__)


def get_db_path(repo_root: Optional[Path] = None) -> Path:
    """
    Get the absolute path to the DuckDB database file.

    Args:
        repo_root: Optional repository root. If None, tries to infer from current file location
                   or current working directory.

    Returns:
        Absolute path to core.duckdb
    """
    if repo_root is None:
        # Try current working directory first (for tests)
        cwd_path = Path.cwd() / "data" / "warehouse" / "core.duckdb"
        if cwd_path.parent.exists():
            return cwd_path

        # Fall back to repo root (for normal usage)
        inferred_root = Path(__file__).resolve().parents[2]
        default_path = inferred_root / "data" / "warehouse" / "core.duckdb"
        return default_path

    return repo_root / "data" / "warehouse" / "core.duckdb"


def get_connection(db_path: Optional[Path] = None) -> duckdb.DuckDBPyConnection:
    """
    Get a DuckDB connection, creating the database file if needed.

    Args:
        db_path: Optional path to database. If None, uses default location.

    Returns:
        DuckDB connection object
    """
    if db_path is None:
        db_path = get_db_path()

    # Ensure parent directory exists
    db_path.parent.mkdir(parents=True, exist_ok=True)

    con = duckdb.connect(str(db_path))
    logger.debug(f"Connected to DuckDB at {db_path}")
    return con


def init_traffic_light_raw_table(con: duckdb.DuckDBPyConnection) -> None:
    """
    Create the traffic_light_raw table if it doesn't exist.

    Schema:
        ts_utc: TIMESTAMP (UTC timestamp of the signal)
        signal: VARCHAR (categorical signal: BLUE, GREEN_POS, etc.)
        scraped_at_utc: TIMESTAMP (when we ingested this record)
        source: VARCHAR (source identifier, e.g., 'csv_replay', 'api_live')

    Uses composite primary key on (ts_utc, source) for idempotency.
    """
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS traffic_light_raw (
            ts_utc TIMESTAMP NOT NULL,
            signal VARCHAR NOT NULL,
            scraped_at_utc TIMESTAMP NOT NULL,
            source VARCHAR NOT NULL,
            PRIMARY KEY (ts_utc, source)
        )
    """
    )
    logger.debug("Ensured traffic_light_raw table exists")


def init_traffic_light_minute_table(con: duckdb.DuckDBPyConnection) -> None:
    """
    Create the traffic_light_minute model table if it doesn't exist.

    Schema:
        ts_utc: TIMESTAMP (minute-level timestamp)
        signal: VARCHAR (categorical signal)
        signal_score: DOUBLE (numeric score: -2 to +2)
    """
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS traffic_light_minute (
            ts_utc TIMESTAMP NOT NULL PRIMARY KEY,
            signal VARCHAR NOT NULL,
            signal_score DOUBLE NOT NULL
        )
    """
    )
    logger.debug("Ensured traffic_light_minute table exists")


def init_traffic_light_metrics_table(con: duckdb.DuckDBPyConnection) -> None:
    """
    Create the traffic_light_metrics table for bonus task (delay metrics).

    Schema:
        day_utc: DATE (day in UTC)
        avg_delay_s: DOUBLE (average delay in seconds between ts_utc and scraped_at_utc)
    """
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS traffic_light_metrics (
            day_utc DATE NOT NULL PRIMARY KEY,
            avg_delay_s DOUBLE NOT NULL
        )
    """
    )
    logger.debug("Ensured traffic_light_metrics table exists")
