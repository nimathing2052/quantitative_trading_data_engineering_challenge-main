from __future__ import annotations

import duckdb
from datetime import datetime, timezone, timedelta
from pathlib import Path
import typer

from challenge import traffic_light, join_forecasts, backfill


# ---------------------------------------------------------------------------
# Main CLI app
# ---------------------------------------------------------------------------

app = typer.Typer(
    help="FlexPower Data Engineering Challenge CLI",
    no_args_is_help=True,
    add_completion=False,
)

# Mount exercise CLIs
app.add_typer(traffic_light.app, name="traffic_light", help="Exercise 1 — Traffic Light")
app.add_typer(join_forecasts.app, name="join_forecasts", help="Exercise 2 — Join Forecasts")
app.add_typer(backfill.app, name="backfill", help="Exercise 3 — Backfill")


# ---------------------------------------------------------------------------
# Hello command (sanity check)
# ---------------------------------------------------------------------------

@app.command()
def hello():
    """Simple sanity check."""
    typer.echo("✅ CLI is working. Try 'traffic_light', 'join_forecasts', or 'backfill' commands.")


# ---------------------------------------------------------------------------
# Verify command
# ---------------------------------------------------------------------------

ROOT = Path(__file__).resolve().parents[2]
DB_PATH = ROOT / "data" / "warehouse" / "core.duckdb"
CHART_PATH = ROOT / "data" / "outputs" / "traffic_light_timeseries.png"


@app.command()
def verify():
    """
    Run integrity checks on the local DuckDB and expected outputs.
    """

    # --- Check DB presence ---
    if not DB_PATH.exists():
        typer.echo(f"❌ No DuckDB found at {DB_PATH}")
        raise typer.Exit(code=1)

    size_bytes = DB_PATH.stat().st_size
    typer.echo(f"💾 DuckDB present ({size_bytes:,} bytes) at {DB_PATH}")

    con = duckdb.connect(str(DB_PATH))
    tables = [r[0] for r in con.execute("SHOW TABLES").fetchall()]
    typer.echo(f"📋 Found tables: {tables}")

    # --- Table existence ---
    expected = {"traffic_light_raw", "stg_trades", "stg_forecasts", "trades_enriched"}
    missing = expected - set(tables)
    if missing:
        typer.echo(f"⚠️ Missing expected tables: {', '.join(sorted(missing))}")
    else:
        typer.echo("✅ All expected tables found.")

    # --- trades_enriched checks ---
    if "trades_enriched" in tables:
        cols = [
            r[1] for r in con.execute("PRAGMA table_info('trades_enriched')").fetchall()
        ]
        tag_cols = {"IDA1", "IDA2", "IDA3"}
        is_wide = bool(tag_cols & set(cols))

        # Row counts
        df_counts = con.execute(
            "SELECT COUNT(*) AS c, COUNT(DISTINCT trade_sk) AS d FROM trades_enriched"
        ).fetchdf()
        c, d = int(df_counts.c.iloc[0]), int(df_counts.d.iloc[0])
        typer.echo(f"🔎 trades_enriched: {c} rows, {d} distinct trade_sk")

        if is_wide:
            typer.echo(
                f"🧭 Detected WIDE output. Tag columns present: {sorted(list(tag_cols & set(cols)))}"
            )
            # Only in WIDE does 1 row per trade_sk make sense:
            if c != d:
                typer.echo(
                    "⚠️ In WIDE form, expected 1 row per trade_sk. Found duplicates."
                )
            else:
                typer.echo("✅ WIDE form shape looks good (unique trade_sk).")
            # We can’t as-of check per tag without selected modified_ts columns in wide form.
            typer.echo(
                "ℹ️ Skipping as-of value check for WIDE form (no per-tag modified_ts)."
            )
        else:
            typer.echo("🧭 No tag columns detected in trades_enriched (LONG form).")
            # Prefer checking LONG helper if present
            if "trades_enriched_long" in tables:
                cnt_long = con.execute(
                    "SELECT COUNT(*) FROM trades_enriched_long"
                ).fetchone()[0]
                typer.echo(f"   ✅ trades_enriched_long present (rows={cnt_long}).")

                # As-of compliance: only check the SELECTED rows in long form
                viol = con.execute("""
                    SELECT COUNT(*)
                    FROM trades_enriched_long
                    WHERE modified_ts > execution_time__utc_
                """).fetchone()[0]
                if viol and viol > 0:
                    typer.echo(
                        f"❌ As-of violation in selected rows: {viol} row(s) with modified_ts > execution_time__utc_."
                    )
                else:
                    typer.echo("✅ As-of rule check passed on selected LONG rows.")
            else:
                # Fall back to basic check on trades_enriched if it includes modified_ts
                if "modified_ts" in set(cols):
                    viol = con.execute("""
                        SELECT COUNT(*)
                        FROM trades_enriched
                        WHERE modified_ts > execution_time__utc_
                    """).fetchone()[0]
                    if viol and viol > 0:
                        typer.echo(
                            f"❌ As-of violation in selected rows: {viol} row(s) with modified_ts > execution_time__utc_."
                        )
                    else:
                        typer.echo("✅ As-of rule check passed on selected rows.")
                else:
                    typer.echo("ℹ️ LONG form detected but no modified_ts column to check as-of compliance.")

    # --- traffic_light chart existence ---
    if CHART_PATH.exists():
        mtime = datetime.fromtimestamp(CHART_PATH.stat().st_mtime, tz=timezone.utc)
        age = datetime.now(timezone.utc) - mtime
        typer.echo(f"🖼️ Chart exists: {CHART_PATH.name} (modified {mtime.isoformat()}, ~{int(age.total_seconds())}s ago)")
        if age > timedelta(days=7):
            typer.echo("⚠️ Chart looks stale (>7 days old). Consider regenerating with 'traffic_light chart'.")
    else:
        typer.echo(f"ℹ️ No chart found at {CHART_PATH}. Run: python -m challenge.cli traffic_light chart")

    typer.echo("🎯 Verification complete.")


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    app()
