"""
Exercise 1 — Stream and visualize the NRV traffic-light signal.

This module handles:
- CSV-based replay ingestion (for development/testing)
- API-based live streaming (for production)
- Idempotent data loading into DuckDB
- Signal modeling and visualization
"""

import logging
from pathlib import Path
from typing import Optional

import duckdb
import pandas as pd
import typer

from challenge.csv_parser import parse_nrv_csv
from challenge.db_utils import (
    get_connection,
    get_db_path,
    init_traffic_light_metrics_table,
    init_traffic_light_minute_table,
    init_traffic_light_raw_table,
)

# signal_to_score imported but not used directly (used in SQL CASE statement)

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)

app = typer.Typer(
    help="Exercise 1 — Stream and visualize the NRV traffic-light signal."
)


def _get_default_csv_path() -> Path:
    """Get default CSV path relative to current working directory or repo root."""
    # Try current working directory first (for tests)
    cwd_path = Path.cwd() / "data" / "inputs" / "NRV_Saldo_Ampel.csv"
    if cwd_path.exists():
        return cwd_path

    # Fall back to repo root (for normal usage)
    repo_root = Path(__file__).resolve().parents[2]
    default_path = repo_root / "data" / "inputs" / "NRV_Saldo_Ampel.csv"
    return default_path


def _get_output_path() -> Path:
    """Get output chart path relative to current working directory or repo root."""
    # Check if we're in a test directory (has outputs/ directly in cwd)
    cwd = Path.cwd()
    test_output_dir = cwd / "outputs"

    # For tests: if outputs/ exists in cwd and we're not in repo root
    repo_root = Path(__file__).resolve().parents[2]
    if test_output_dir.exists() and cwd != repo_root:
        test_output_dir.mkdir(parents=True, exist_ok=True)
        return test_output_dir / "traffic_light_timeseries.png"

    # For normal usage: use data/outputs/ from repo root
    default_output_dir = repo_root / "data" / "outputs"
    default_output_dir.mkdir(parents=True, exist_ok=True)
    return default_output_dir / "traffic_light_timeseries.png"


@app.command()
def stream(
    mode: str = typer.Option("replay", help="Ingestion mode: 'replay' or 'live'."),
    csv: Optional[Path] = typer.Option(None, help="Path to local CSV for replay mode."),
    speed: str = typer.Option(
        "10x", help="Optional replay speed hint (not yet implemented)."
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
    Ingest traffic light data from CSV (replay mode) or API (live mode).

    Writes to DuckDB table: traffic_light_raw(ts_utc, signal, scraped_at_utc, source)
    Ensures idempotency via composite primary key (ts_utc, source).
    """
    logger.info(f"Starting ingestion in {mode} mode")

    if mode == "replay":
        # Use provided CSV or default
        csv_path = csv if csv else _get_default_csv_path()

        if not csv_path.exists():
            typer.echo(f"❌ CSV file not found: {csv_path}")
            raise typer.Exit(code=1)

        typer.echo(f"📂 Replaying from CSV: {csv_path}")

        # Parse CSV
        df = parse_nrv_csv(csv_path, source="csv_replay")

        if len(df) == 0:
            typer.echo("⚠️ No valid rows found in CSV")
            raise typer.Exit(code=1)

        # Connect to database
        db_path = get_db_path()
        con = get_connection(db_path)

        # Initialize table
        init_traffic_light_raw_table(con)

        # Handle backfill mode: delete existing data in window
        if backfill:
            if not start or not end:
                typer.echo("❌ --start and --end required when using --backfill")
                raise typer.Exit(code=1)
            from datetime import datetime as dt

            start_ts = dt.fromisoformat(start).replace(hour=0, minute=0, second=0)
            end_ts = dt.fromisoformat(end).replace(hour=23, minute=59, second=59)
            con.execute(
                "DELETE FROM traffic_light_raw WHERE source = 'csv_replay' AND ts_utc >= ? AND ts_utc <= ?",
                [start_ts, end_ts],
            )
            typer.echo(f"🗑️  Deleted existing data in window {start} to {end}")

        # Insert with idempotency using DuckDB's ability to handle primary key conflicts
        # We'll use a temp table and then INSERT with conflict handling
        # DuckDB doesn't have INSERT ... ON CONFLICT, so we filter out existing rows first
        existing = con.execute(
            "SELECT ts_utc, source FROM traffic_light_raw WHERE source = 'csv_replay'"
        ).fetchdf()

        if len(existing) > 0:
            # Filter out rows that already exist
            existing_keys = set(zip(existing["ts_utc"], existing["source"]))
            df_keys = set(zip(df["ts_utc"], df["source"]))
            new_rows = df_keys - existing_keys

            if new_rows:
                # Create DataFrame with only new rows
                df_new = df[
                    df.apply(
                        lambda row: (row["ts_utc"], row["source"]) in new_rows, axis=1
                    )
                ]
                if len(df_new) > 0:
                    con.execute("INSERT INTO traffic_light_raw SELECT * FROM df_new")
                    inserted = len(df_new)
                else:
                    inserted = 0
            else:
                inserted = 0
        else:
            # First time loading - insert all rows
            con.execute("INSERT INTO traffic_light_raw SELECT * FROM df")
            inserted = len(df)

        # Get stats
        total_count = con.execute("SELECT COUNT(*) FROM traffic_light_raw").fetchone()[
            0
        ]
        last_ts = con.execute(
            "SELECT MAX(ts_utc) FROM traffic_light_raw WHERE source = 'csv_replay'"
        ).fetchone()[0]

        typer.echo(f"✅ Ingested {inserted} new rows (total: {total_count})")
        typer.echo(f"📅 Last timestamp: {last_ts}")

        # Compute and store delay metrics (bonus task)
        _compute_delay_metrics(con)

        con.close()

    elif mode == "live":
        typer.echo("⚠️ Live API mode not yet implemented")
        typer.echo("💡 Use 'replay' mode with CSV for now")
        raise typer.Exit(code=1)
    else:
        typer.echo(f"❌ Unknown mode: {mode}. Use 'replay' or 'live'")
        raise typer.Exit(code=1)


def _compute_delay_metrics(con: duckdb.DuckDBPyConnection) -> None:
    """
    Compute average delay metrics (bonus task).
    Delay = scraped_at_utc - ts_utc (time between signal timestamp and when we scraped it).
    """
    init_traffic_light_metrics_table(con)

    # Compute daily average delays
    # DuckDB doesn't support INSERT OR REPLACE, so we delete and insert
    con.execute("DELETE FROM traffic_light_metrics")
    # Compute delay as difference in epoch seconds
    # Check if table has samples column (might have been created differently)
    table_info = con.execute("PRAGMA table_info(traffic_light_metrics)").fetchall()
    has_samples = any(col[1] == "samples" for col in table_info)

    if has_samples:
        con.execute(
            """
            INSERT INTO traffic_light_metrics
            SELECT
                CAST(ts_utc AS DATE) AS day_utc,
                AVG(EPOCH(scraped_at_utc) - EPOCH(ts_utc)) AS avg_delay_s,
                COUNT(*) AS samples
            FROM traffic_light_raw
            WHERE source = 'csv_replay'
            GROUP BY CAST(ts_utc AS DATE)
            ORDER BY day_utc DESC
        """
        )
    else:
        con.execute(
            """
            INSERT INTO traffic_light_metrics
            SELECT
                CAST(ts_utc AS DATE) AS day_utc,
                AVG(EPOCH(scraped_at_utc) - EPOCH(ts_utc)) AS avg_delay_s
            FROM traffic_light_raw
            WHERE source = 'csv_replay'
            GROUP BY CAST(ts_utc AS DATE)
            ORDER BY day_utc DESC
        """
        )

    # Log summary
    metrics = con.execute(
        "SELECT day_utc, avg_delay_s FROM traffic_light_metrics ORDER BY day_utc DESC LIMIT 5"
    ).fetchdf()

    if len(metrics) > 0:
        logger.info("Delay metrics computed:")
        for _, row in metrics.iterrows():
            logger.info(f"  {row['day_utc']}: avg delay = {row['avg_delay_s']:.1f}s")


@app.command()
def chart():
    """
    Generate a time series chart of the traffic light signal score.

    Reads from traffic_light_minute table and saves to data/outputs/traffic_light_timeseries.png
    """
    logger.info("Generating traffic light chart")

    db_path = get_db_path()
    if not db_path.exists():
        typer.echo(f"❌ Database not found at {db_path}")
        typer.echo("💡 Run 'traffic_light stream' first to ingest data")
        raise typer.Exit(code=1)

    con = get_connection(db_path)

    # Ensure model table exists and is populated
    init_traffic_light_minute_table(con)

    # Check if raw data exists
    raw_count = con.execute("SELECT COUNT(*) FROM traffic_light_raw").fetchone()[0]
    if raw_count == 0:
        typer.echo("❌ No data in traffic_light_raw table")
        typer.echo("💡 Run 'traffic_light stream' first to ingest data")
        con.close()
        raise typer.Exit(code=1)

    # Populate model table from raw data
    # DuckDB doesn't have DISTINCT ON, so we use ROW_NUMBER window function
    # Get the latest signal per timestamp, prioritizing csv_replay source
    con.execute(
        """
        CREATE OR REPLACE TEMP VIEW latest_signals AS
        SELECT
            ts_utc,
            signal,
            source,
            ROW_NUMBER() OVER (
                PARTITION BY ts_utc 
                ORDER BY 
                    CASE WHEN source = 'csv_replay' THEN 0 ELSE 1 END,
                    scraped_at_utc DESC
            ) AS rn
        FROM traffic_light_raw
    """
    )

    # DuckDB doesn't support INSERT OR REPLACE, so we delete and insert
    con.execute("DELETE FROM traffic_light_minute")

    # Prefer csv_replay source, but include all sources if csv_replay doesn't exist
    # Check if csv_replay data exists
    csv_replay_count = con.execute(
        "SELECT COUNT(*) FROM traffic_light_raw WHERE source = 'csv_replay'"
    ).fetchone()[0]

    if csv_replay_count > 0:
        # Use only csv_replay source for consistency
        source_filter = "source = 'csv_replay' AND rn = 1"
    else:
        # Fallback to all sources if csv_replay doesn't exist
        source_filter = "rn = 1"

    con.execute(
        f"""
        INSERT INTO traffic_light_minute
        SELECT
            ts_utc,
            signal,
            CASE signal
                WHEN 'RED_POS' THEN 2.0
                WHEN 'YELLOW_POS' THEN 1.5
                WHEN 'GREEN_POS' THEN 1.0
                WHEN 'BLUE' THEN 0.0
                WHEN 'GREEN_NEG' THEN -1.0
                WHEN 'YELLOW_NEG' THEN -1.5
                WHEN 'RED_NEG' THEN -2.0
                ELSE 0.0
            END AS signal_score
        FROM latest_signals
        WHERE {source_filter}
        ORDER BY ts_utc
        """
    )

    # Read data for plotting
    df = con.execute(
        "SELECT ts_utc, signal, signal_score FROM traffic_light_minute ORDER BY ts_utc"
    ).fetchdf()

    if len(df) == 0:
        typer.echo("❌ No data in traffic_light_minute table")
        con.close()
        raise typer.Exit(code=1)

    # Generate chart
    try:
        import matplotlib.pyplot as plt
        import matplotlib.dates as mdates
        from datetime import timedelta

        # Convert ts_utc to datetime if needed
        if not pd.api.types.is_datetime64_any_dtype(df["ts_utc"]):
            df["ts_utc"] = pd.to_datetime(df["ts_utc"])

        # Sort by timestamp
        df = df.sort_values("ts_utc").reset_index(drop=True)

        # Calculate time span and detect gaps
        time_span = df["ts_utc"].max() - df["ts_utc"].min()
        total_hours = time_span.total_seconds() / 3600
        total_days = time_span.days

        # Detect data gaps (only for longer time series to avoid noise)
        gap_info = []
        gap_count = 0
        if total_days > 7:
            # Only detect gaps for time series > 7 days
            df["time_diff"] = df["ts_utc"].diff()
            gap_threshold = timedelta(hours=2)
            gaps = df[df["time_diff"] > gap_threshold].copy()
            gap_count = len(gaps)
            if gap_count > 0:
                for _, gap_row in gaps.iterrows():
                    gap_start = gap_row["ts_utc"] - gap_row["time_diff"]
                    gap_duration = gap_row["time_diff"]
                    gap_info.append(
                        {
                            "start": gap_start,
                            "end": gap_row["ts_utc"],
                            "duration_hours": gap_duration.total_seconds() / 3600,
                        }
                    )
        else:
            logger.info("Skipping gap detection for short time series (< 7 days)")

        # Dynamic figure sizing and x-axis formatting based on actual data range
        if total_days <= 2:
            major_hours = 6  # Every 6 hours for 2-day view
            minor_hours = 1  # Hourly minor ticks
            date_format = "%b %d\n%H:%M"  # "Nov 17\n00:00"
            fig_width = 16
            fig_height = 7
        elif total_days <= 7:
            major_hours = 12  # Every 12 hours
            minor_hours = 3  # Every 3 hours
            date_format = "%m/%d\n%H:%M"  # "11/17\n00:00"
            fig_width = 18
            fig_height = 7
        else:
            major_hours = 24  # Daily ticks for longer periods
            minor_hours = 6  # Every 6 hours
            date_format = "%Y-%m-%d"  # "2025-11-17"
            fig_width = 20
            fig_height = 7

        fig, ax = plt.subplots(figsize=(fig_width, fig_height))

        # Color-coded y-axis bands for discrete signal values
        # Signals are discrete: -2.0, -1.5, -1.0, 0.0, 1.0, 1.5, 2.0
        # Create zones around each discrete value

        signal_zones = [
            # (y_min, y_max, color, label)
            (-2.2, -1.75, "#ffcccc", "RED_NEG (-2.0)"),
            (-1.75, -1.25, "#ffffcc", "YELLOW_NEG (-1.5)"),
            (-1.25, -0.5, "#ccffdd", "GREEN_NEG (-1.0)"),
            (-0.5, 0.5, "#ccffff", "BLUE (0.0)"),
            (0.5, 1.25, "#ccffdd", "GREEN_POS (+1.0)"),
            (1.25, 1.75, "#ffffcc", "YELLOW_POS (+1.5)"),
            (1.75, 2.2, "#ffcccc", "RED_POS (+2.0)"),
        ]

        for y_min, y_max, color, label in signal_zones:
            ax.axhspan(y_min, y_max, alpha=0.15, color=color, zorder=0)

        # Plot step chart for discrete signal changes
        ax.step(
            df["ts_utc"],
            df["signal_score"],
            where="post",
            linewidth=2.0,
            color="steelblue",
            alpha=0.9,
            zorder=3,
            label="Signal Score",
        )

        # Mark data gaps with vertical lines and annotations
        for gap in gap_info:
            gap_mid = gap["start"] + (gap["end"] - gap["start"]) / 2
            ax.axvline(
                x=gap_mid,
                color="gray",
                linestyle="--",
                linewidth=1.5,
                alpha=0.6,
                zorder=2,
            )
            # Add gap annotation
            ax.text(
                gap_mid,
                ax.get_ylim()[1] * 0.95,
                f"Gap: {gap['duration_hours']:.1f}h",
                ha="center",
                va="top",
                fontsize=8,
                bbox=dict(boxstyle="round,pad=0.3", facecolor="yellow", alpha=0.7),
                rotation=90,
                zorder=4,
            )

        # X-axis configuration: adaptive formatting based on time span
        ax.xaxis.set_major_locator(mdates.HourLocator(interval=major_hours))
        ax.xaxis.set_major_formatter(mdates.DateFormatter(date_format))
        ax.xaxis.set_minor_locator(mdates.HourLocator(interval=minor_hours))

        # Rotate labels only if needed (for longer time spans)
        if total_days > 7:
            plt.setp(ax.xaxis.get_majorticklabels(), rotation=45, ha="right")
        else:
            plt.setp(ax.xaxis.get_majorticklabels(), rotation=0, ha="center")

        ax.tick_params(axis="x", which="major", labelsize=9)
        ax.tick_params(axis="x", which="minor", labelsize=7)

        # Y-axis configuration
        ax.set_ylim(-2.2, 2.2)
        ax.set_yticks([-2, -1.5, -1, -0.5, 0, 0.5, 1, 1.5, 2])
        ax.set_ylabel("Signal Score", fontsize=12, fontweight="medium")
        ax.tick_params(axis="y", which="major", labelsize=10)

        # Add reference lines at exact discrete signal values
        for y_val in [-2.0, -1.5, -1.0, 0.0, 1.0, 1.5, 2.0]:
            ax.axhline(
                y=y_val,
                color="gray",
                linestyle="--",
                alpha=0.3,
                linewidth=0.8,
                zorder=1,
            )

        # Labels and title
        ax.set_xlabel("Time (UTC)", fontsize=12, fontweight="medium")
        ax.set_title(
            "NRV Traffic Light Signal Time Series",
            fontsize=14,
            fontweight="bold",
            pad=15,
        )
        ax.grid(True, alpha=0.2, linestyle="-", linewidth=0.5, zorder=1)

        # Create information inset/annotation box
        info_text = []
        info_text.append(
            f"Data Range: {df['ts_utc'].min().strftime('%Y-%m-%d %H:%M')} to {df['ts_utc'].max().strftime('%Y-%m-%d %H:%M')} UTC"
        )
        info_text.append(f"Duration: {total_days:.1f} days ({total_hours:.1f} hours)")
        info_text.append(f"Sample Count: {len(df):,} points")
        info_text.append(f"Expected Points: ~{int(total_hours * 60):,} (1/min)")
        coverage_pct = (len(df) / (total_hours * 60)) * 100 if total_hours > 0 else 0
        info_text.append(f"Coverage: {coverage_pct:.1f}%")

        if gap_count > 0:
            total_gap_hours = sum(g["duration_hours"] for g in gap_info)
            info_text.append(f"Data Gaps: {gap_count} ({total_gap_hours:.1f}h total)")
        else:
            info_text.append("Data Gaps: None detected")

        # Add text box with statistics
        info_str = "\n".join(info_text)
        ax.text(
            0.02,
            0.98,
            info_str,
            transform=ax.transAxes,
            fontsize=9,
            verticalalignment="top",
            bbox=dict(
                boxstyle="round,pad=0.5",
                facecolor="wheat",
                alpha=0.8,
                edgecolor="black",
                linewidth=1,
            ),
            family="monospace",
            zorder=5,
        )

        # Handle empty or sparse periods
        if len(df) == 0:
            ax.text(
                0.5,
                0.5,
                "No data available for the selected time period",
                transform=ax.transAxes,
                ha="center",
                va="center",
                fontsize=14,
                style="italic",
                bbox=dict(boxstyle="round,pad=1", facecolor="yellow", alpha=0.7),
            )
        elif len(df) < 10:
            ax.text(
                0.5,
                0.95,
                f"⚠️ Sparse data: Only {len(df)} points available",
                transform=ax.transAxes,
                ha="center",
                va="top",
                fontsize=11,
                style="italic",
                bbox=dict(boxstyle="round,pad=0.5", facecolor="orange", alpha=0.7),
                zorder=6,
            )

        plt.tight_layout(pad=2.0)

        output_path = _get_output_path()
        plt.savefig(output_path, dpi=150, bbox_inches="tight", facecolor="white")
        plt.close()

        typer.echo(f"✅ Chart saved to {output_path}")
        typer.echo(f"📊 Plotted {len(df)} data points over {total_days:.1f} days")
        if gap_count > 0:
            typer.echo(f"⚠️  Detected {gap_count} data gap(s)")

    except ImportError:
        typer.echo("❌ matplotlib not available. Install with: pip install matplotlib")
        con.close()
        raise typer.Exit(code=1)

    con.close()
