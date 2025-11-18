"""
CSV parser for NRV traffic light data.
Handles German CSV format with semicolon delimiters and CET/CEST timezone conversion.
"""

import logging
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

try:
    import pytz
except ImportError:
    pytz = None
    logging.warning("pytz not available, using simple timezone offset")

from challenge.signal_mapping import is_valid_signal

logger = logging.getLogger(__name__)


def parse_nrv_csv(csv_path: Path, source: str = "csv_replay") -> pd.DataFrame:
    """
    Parse the NRV traffic light CSV file into a normalized DataFrame.

    Critical handling:
    - German date format: DD.MM.YYYY (NOT MM.DD.YYYY)
    - Semicolon delimiter
    - UTF-8 BOM encoding support
    - CET → UTC timezone conversion with proper DST handling

    Expected CSV format (semicolon-delimited):
        Datum;Zeit;Zeitzone;berechneter Quotient (je nach eingestelltem Aggregierungsintervall)
        e.g., "17.11.2025;00:01;CET;BLUE"

    Args:
        csv_path: Path to the CSV file
        source: Source identifier for tracking (default: "csv_replay")

    Returns:
        DataFrame with columns: ts_utc, signal, scraped_at_utc, source

    Raises:
        FileNotFoundError: If CSV file doesn't exist
        ValueError: If CSV format is invalid
    """
    if not csv_path.exists():
        raise FileNotFoundError(f"CSV file not found: {csv_path}")

    logger.info(f"Parsing CSV from {csv_path}")

    # Read CSV with correct settings - handle BOM if present
    try:
        df = pd.read_csv(
            csv_path,
            sep=";",
            encoding="utf-8-sig",  # Handle UTF-8 BOM
            dtype={
                "Datum": str,
                "Zeit": str,
                "Zeitzone": str,
            },
        )
    except UnicodeDecodeError:
        # Fallback to regular utf-8 if no BOM
        df = pd.read_csv(
            csv_path,
            sep=";",
            encoding="utf-8",
            dtype={
                "Datum": str,
                "Zeit": str,
                "Zeitzone": str,
            },
        )

    # Rename German columns to English for easier handling
    column_mapping = {
        "Datum": "date",
        "Zeit": "time",
        "Zeitzone": "timezone",
        "berechneter Quotient (je nach eingestelltem Aggregierungsintervall)": "signal",
    }

    # Only rename columns that exist
    df = df.rename(columns={k: v for k, v in column_mapping.items() if k in df.columns})

    # Remove any rows with missing data
    df = df.dropna(subset=["date", "time", "signal"])

    # Combine date and time, then parse with explicit German format
    df["datetime_str"] = df["date"] + " " + df["time"]

    # CRITICAL: Parse German date format DD.MM.YYYY with explicit format and dayfirst
    # This prevents misinterpretation as MM.DD.YYYY (American format)
    df["datetime_local"] = pd.to_datetime(
        df["datetime_str"],
        format="%d.%m.%Y %H:%M",  # Explicit German format
        dayfirst=True,  # Safety flag to ensure DD.MM interpretation
        errors="coerce",
    )

    # Drop rows where datetime parsing failed
    failed_count = df["datetime_local"].isna().sum()
    if failed_count > 0:
        logger.warning(f"Dropped {failed_count} rows with invalid date/time format")
    df = df.dropna(subset=["datetime_local"])

    # Convert CET to UTC with proper timezone handling
    if pytz is not None:
        # Use pytz for proper CET/CEST handling (DST-aware)
        cet = pytz.timezone("Europe/Berlin")  # CET/CEST timezone

        # Localize to CET first, then convert to UTC
        df["ts_utc"] = df["datetime_local"].apply(
            lambda dt: cet.localize(dt, is_dst=None).astimezone(pytz.UTC)
        )
    else:
        # Fallback: simple offset (CET = UTC+1, CEST = UTC+2)
        # Assume CET for November (winter time)
        from datetime import timedelta

        cet_offset = timedelta(hours=1)
        df["ts_utc"] = df["datetime_local"] - cet_offset
        logger.warning(
            "Using simple timezone offset (pytz not available). Install pytz for DST-aware conversion."
        )

    # Remove timezone info for DuckDB compatibility
    df["ts_utc"] = df["ts_utc"].dt.tz_localize(None)

    # Clean signal column
    df["signal"] = df["signal"].str.strip().str.upper()

    # Filter out invalid signals (e.g., header rows that slipped through)
    valid_mask = df["signal"].apply(is_valid_signal)
    invalid_count = (~valid_mask).sum()
    if invalid_count > 0:
        logger.warning(
            f"Filtered out {invalid_count} rows with invalid signals. "
            f"Invalid signals: {df[~valid_mask]['signal'].unique().tolist()}"
        )
    df = df[valid_mask].copy()

    # Add metadata columns
    now_utc = datetime.now(timezone.utc).replace(tzinfo=None)
    df["scraped_at_utc"] = now_utc
    df["source"] = source

    # Select and reorder final columns
    result = df[["ts_utc", "signal", "scraped_at_utc", "source"]].copy()

    # Sort by timestamp
    result = result.sort_values("ts_utc").reset_index(drop=True)

    # Validate date range (should be recent, not months old)
    if len(result) > 0:
        date_range = result["ts_utc"].max() - result["ts_utc"].min()
        if date_range.days > 30:
            logger.warning(
                f"⚠️ Suspicious date range: {date_range.days} days. "
                f"Check if dates are being parsed correctly (DD.MM.YYYY vs MM.DD.YYYY). "
                f"Date range: {result['ts_utc'].min()} to {result['ts_utc'].max()}"
            )

    logger.info(
        f"Parsed {len(result)} rows from {result['ts_utc'].min() if len(result) > 0 else 'N/A'} "
        f"to {result['ts_utc'].max() if len(result) > 0 else 'N/A'}"
    )

    return result
