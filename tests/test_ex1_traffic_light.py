from pathlib import Path
from conftest import run_cli, open_duck


def test_ingest_idempotent(tmp_repo):
    # first run
    run_cli(["traffic_light", "stream"], cwd=tmp_repo["workdir"])
    # Database is created at data/warehouse/core.duckdb relative to workdir
    db_path = Path(tmp_repo["workdir"]) / "data" / "warehouse" / "core.duckdb"
    con = open_duck(str(db_path))
    n1 = con.execute("SELECT COUNT(*) FROM traffic_light_raw").fetchone()[0]
    con.close()

    # second run should not duplicate
    run_cli(["traffic_light", "stream"], cwd=tmp_repo["workdir"])
    con = open_duck(str(db_path))
    n2 = con.execute("SELECT COUNT(*) FROM traffic_light_raw").fetchone()[0]
    con.close()

    assert n2 == n1, "Ingestion is not idempotent (row count changed)"


def test_model_and_chart(tmp_repo):
    # First ingest data
    run_cli(["traffic_light", "stream"], cwd=tmp_repo["workdir"])
    # Then generate chart
    run_cli(["traffic_light", "chart"], cwd=tmp_repo["workdir"])
    # Database is created at data/warehouse/core.duckdb relative to workdir
    db_path = Path(tmp_repo["workdir"]) / "data" / "warehouse" / "core.duckdb"
    con = open_duck(str(db_path))
    # model table present with required columns
    cols = {r[0] for r in con.execute("DESCRIBE traffic_light_minute").fetchall()}
    for c in ["ts_utc", "signal", "signal_score"]:
        assert c in cols
    con.close()
    # chart exists
    out = Path(tmp_repo["workdir"]) / "outputs" / "traffic_light_timeseries.png"
    assert out.exists()
