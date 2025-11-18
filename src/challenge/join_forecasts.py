from pathlib import Path
from typing import Optional

import duckdb
import typer

DB_PATH = Path("data/warehouse/core.duckdb")
INPUT_DIR = Path("data/inputs")

app = typer.Typer(help="Exercise 2 — Join public trades with latest forecasts.")


def _connect() -> duckdb.DuckDBPyConnection:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    return duckdb.connect(str(DB_PATH))


def _p(p: Path) -> str:
    return str(p).replace("\\", "/")


def _stage_inputs(con: duckdb.DuckDBPyConnection, trades_csv: Path, forecasts_csv: Path) -> None:
    """
    TODO:
    - Read CSVs into staging tables with explicit types:
        stg_trades(execution_time__utc_, delivery_start__utc_, delivery_end__utc_,
                   price__unit_per_mwh_, volume__mw_)
        stg_forecasts(curve_name, tag, delivery_start, delivery_end, value, modified_ts)
    - Prefer explicit CASTs; ignore malformed rows if needed.
    """
    typer.echo(f"[TODO] stage inputs from {trades_csv} and {forecasts_csv}")


def _make_trade_sk(con: duckdb.DuckDBPyConnection) -> None:
    """
    TODO:
    - Create a stable surrogate key for trades (e.g., md5 of key fields)
    - Save a base table with that key (e.g., trades_base)
    """
    typer.echo("[TODO] make_trade_sk() → create trades_base with trade_sk")


def _build_enriched_long(con: duckdb.DuckDBPyConnection, tags: Optional[str]) -> None:
    """
    TODO:
    - Interval coverage: forecast covers [delivery_start__utc_, delivery_end__utc_]
    - As-of: modified_ts <= execution_time__utc_
    - Pick latest version per (trade_sk, tag) by modified_ts DESC
    - Save as trades_enriched_long
    """
    typer.echo(f"[TODO] build enriched LONG (tags={tags})")


def _build_enriched_wide(con: duckdb.DuckDBPyConnection, tags: Optional[str]) -> None:
    """
    TODO:
    - Build trades_enriched_long first (as-of correct)
    - Pivot tags into columns (IDA1/IDA2/IDA3, etc.) into trades_enriched
    """
    typer.echo(f"[TODO] build enriched WIDE (tags={tags})")


def _build_enriched_long_exposed(con: duckdb.DuckDBPyConnection) -> None:
    """
    TODO:
    - Optionally mirror the long form into 'trades_enriched' (long shape) for consistency
    """
    typer.echo("[TODO] expose LONG into trades_enriched")


@app.command()
def run(
    form: str = typer.Option("long", help="Output shape: 'long' or 'wide'."),
    tags: str = typer.Option("", help="Optional CSV list of tags to include, e.g. 'IDA1,IDA2'."),
    trades_csv: Path = typer.Option(INPUT_DIR / "public_trades.csv", help="Path to public trades CSV"),
    forecasts_csv: Path = typer.Option(INPUT_DIR / "forecasts.csv", help="Path to forecasts CSV"),
):
    """
    Stage trades & forecasts and produce an enriched table with as-of forecasts.
    """
    con = _connect()
    if not trades_csv.exists():
        typer.echo(f"❌ Missing {trades_csv}. See README's Download section.")
        raise typer.Exit(code=1)
    if not forecasts_csv.exists():
        typer.echo(f"❌ Missing {forecasts_csv}. See README's Download section.")
        raise typer.Exit(code=1)

    _stage_inputs(con, trades_csv, forecasts_csv)
    _make_trade_sk(con)

    if form.lower() == "wide":
        _build_enriched_wide(con, tags or None)
        typer.echo(f"✅ Wrote trades_enriched (wide) → {DB_PATH}")
    else:
        _build_enriched_long(con, tags or None)
        _build_enriched_long_exposed(con)
        typer.echo(f"✅ Wrote trades_enriched (long) → {DB_PATH}")
