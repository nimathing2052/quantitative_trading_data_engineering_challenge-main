import os
import sys
import subprocess
from pathlib import Path

import duckdb
import pytest


@pytest.fixture()
def tmp_repo(tmp_path):
    """
    Isolated workspace with a fresh DuckDB path and output dir.
    Sets up directory structure matching the repo layout for tests.
    """
    work = tmp_path
    db = work / "core.duckdb"
    out = work / "outputs"
    out.mkdir(exist_ok=True, parents=True)

    # Set up data/inputs directory structure for CSV files
    data_inputs = work / "data" / "inputs"
    data_inputs.mkdir(parents=True, exist_ok=True)

    # Create a minimal sample CSV for testing (if not provided via --csv)
    sample_csv = data_inputs / "NRV_Saldo_Ampel.csv"
    if not sample_csv.exists():
        sample_csv.write_text(
            "Datum;Zeit;Zeitzone;berechneter Quotient (je nach eingestelltem Aggregierungsintervall)\n"
            "17.11.2025;00:01;CET;BLUE\n"
            "17.11.2025;00:02;CET;GREEN_POS\n"
            "17.11.2025;00:03;CET;YELLOW_POS\n",
            encoding="utf-8",
        )

    # Set up data/warehouse directory for database
    data_warehouse = work / "data" / "warehouse"
    data_warehouse.mkdir(parents=True, exist_ok=True)

    return {"workdir": work, "db_path": str(db), "outdir": str(out)}


def run_cli(args, cwd=None):
    """
    Run `python -m challenge.cli ...` and fail fast on non-zero exit.
    The candidate's CLI should implement the subcommands used in tests.
    """
    # Find repo root (where src/ directory is)
    repo_root = Path(__file__).resolve().parents[1]
    src_path = repo_root / "src"

    # Set PYTHONPATH to include src directory
    env = os.environ.copy()
    current_pythonpath = env.get("PYTHONPATH", "")
    if current_pythonpath:
        env["PYTHONPATH"] = f"{src_path}:{current_pythonpath}"
    else:
        env["PYTHONPATH"] = str(src_path)

    cmd = [sys.executable, "-m", "challenge.cli"] + list(args)
    proc = subprocess.run(cmd, cwd=cwd, env=env, capture_output=True, text=True)
    if proc.returncode != 0:
        raise AssertionError(
            "Command failed: {cmd}\nCWD: {cwd}\nSTDOUT:\n{out}\nSTDERR:\n{err}".format(
                cmd=" ".join(cmd),
                cwd=str(cwd) if cwd else str(Path.cwd()),
                out=proc.stdout,
                err=proc.stderr,
            )
        )
    return proc


def open_duck(db_path: str):
    """Helper to open a DuckDB connection to the given file path."""
    return duckdb.connect(db_path)


@pytest.fixture()
def sample_traffic_csv(tmp_path) -> str:
    """
    Synthetic traffic-light replay data (5 minutes).
    Columns: ts_utc, signal, scraped_at_utc, source
    This is NOT sourced from any provider; purely fabricated for testing.
    """
    p = tmp_path / "traffic_light_sample.csv"
    p.write_text(
        (
            "ts_utc,signal,scraped_at_utc,source\n"
            "2025-07-01T00:00:00Z,GREEN,2025-07-01T00:01:58Z,synthetic\n"
            "2025-07-01T00:01:00Z,GREEN,2025-07-01T00:02:01Z,synthetic\n"
            "2025-07-01T00:02:00Z,YELLOW_POS,2025-07-01T00:04:00Z,synthetic\n"
            "2025-07-01T00:03:00Z,RED_POS,2025-07-01T00:05:59Z,synthetic\n"
            "2025-07-01T00:04:00Z,RED_NEG,2025-07-01T00:06:05Z,synthetic\n"
        ),
        encoding="utf-8",
    )
    return str(p)


@pytest.fixture()
def sample_trades_csv(tmp_path) -> str:
    """
    Synthetic public trades (15-min granularity) with a near-duplicate row
    to ensure the solution uses a stable surrogate key instead of relying
    on a unique index.
    Columns:
    execution_time__utc_,delivery_start__utc_,delivery_end__utc_,price__unit_per_mwh_,volume__mw_
    """
    p = tmp_path / "trades.csv"
    # Note: two rows share same exec & delivery window with different volumes.
    p.write_text(
        (
            "execution_time__utc_,delivery_start__utc_,delivery_end__utc_,price__unit_per_mwh_,volume__mw_\n"
            "2025-07-01T00:10:30Z,2025-07-01T01:00:00Z,2025-07-01T01:15:00Z,100.0,1.0\n"
            "2025-07-01T00:10:30Z,2025-07-01T01:00:00Z,2025-07-01T01:15:00Z,100.0,2.0\n"
            "2025-07-01T00:40:00Z,2025-07-01T01:15:00Z,2025-07-01T01:30:00Z,110.0,0.5\n"
        ),
        encoding="utf-8",
    )
    return str(p)


@pytest.fixture()
def sample_forecasts_csv(tmp_path) -> str:
    """
    Synthetic forecasts with mixed granularity and two versions per slot.
    This data is fully artificial and safe to distribute.
    Columns:
    curve_name,tag,delivery_start,delivery_end,value,modified_ts
    """
    p = tmp_path / "forecasts.csv"
    curve = "synthetic auction €/MWh CET 15m"  # anonymized curve name
    p.write_text(
        (
            "curve_name,tag,delivery_start,delivery_end,value,modified_ts\n"
            f"{curve},IDA1,2025-07-01T01:00:00Z,2025-07-01T02:00:00Z,80.0,2025-07-01T00:05:00Z\n"
            f"{curve},IDA1,2025-07-01T01:00:00Z,2025-07-01T02:00:00Z,88.0,2025-07-01T00:20:00Z\n"
            f"{curve},IDA2,2025-07-01T01:15:00Z,2025-07-01T01:30:00Z,90.0,2025-07-01T00:10:00Z\n"
            f"{curve},IDA2,2025-07-01T01:15:00Z,2025-07-01T01:30:00Z,95.0,2025-07-01T00:35:00Z\n"
        ),
        encoding="utf-8",
    )
    return str(p)
