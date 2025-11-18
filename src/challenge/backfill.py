import typer
from datetime import datetime
from pathlib import Path
import duckdb

DB_PATH = Path("data/warehouse/core.duckdb")
app = typer.Typer(help="Exercise 3 — Implement backfill mode for pipelines.")


@app.command()
def run(
    start: str = typer.Option(..., help="Start date (YYYY-MM-DD) of backfill window."),
    end: str = typer.Option(..., help="End date (YYYY-MM-DD, inclusive) of backfill window."),
    replace: bool = typer.Option(True, help="Whether to replace existing data in the window."),
):
    """
    TODO:
    - Parse the start/end window.
    - Delete existing rows in that window (if replace=True).
    - Re-insert deterministic data for that range.
    - Ensure idempotency of the whole run.
    """
    start_dt = datetime.fromisoformat(start)
    end_dt = datetime.fromisoformat(end)
    typer.echo(f"[TODO] backfill from {start_dt.date()} to {end_dt.date()} (replace={replace})")

    if not DB_PATH.exists():
        typer.echo("ℹ️ No DuckDB yet; create tables via other exercises first.")
        raise typer.Exit()
    con = duckdb.connect(str(DB_PATH))
    tables = [r[0] for r in con.execute("SHOW TABLES").fetchall()]
    typer.echo(f"📦 Found tables: {tables}")
