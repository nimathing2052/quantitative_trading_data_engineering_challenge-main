import typer
from pathlib import Path

app = typer.Typer(help="Exercise 1 — Stream and visualize the NRV traffic-light signal.")

DB_PATH = Path("data/warehouse/core.duckdb")
OUTPUT_PATH = Path("data/outputs/traffic_light_timeseries.png")


@app.command()
def stream(
    mode: str = typer.Option("replay", help="Ingestion mode: 'replay' or 'live'."),
    csv: Path = typer.Option(None, help="Path to local CSV for replay mode."),
    speed: str = typer.Option("10x", help="Optional replay speed hint."),
):
    """
    TODO:
    - Implement fetching / polling (or CSV replay)
    - Write rows to DuckDB: traffic_light_raw(ts_utc, signal, scraped_at_utc, source)
    - Ensure idempotency on reruns
    - Log basic stats (rows ingested, last ts)
    """
    typer.echo(f"[TODO] stream(mode={mode}, csv={csv}, speed={speed}) → write to {DB_PATH}")


@app.command()
def chart():
    """
    TODO:
    - Read traffic_light_raw (or a modeled table you derive)
    - Map signal → numeric score
    - Render a step/line chart and save to data/outputs/traffic_light_timeseries.png
    """
    typer.echo(f"[TODO] chart() → write {OUTPUT_PATH}")
