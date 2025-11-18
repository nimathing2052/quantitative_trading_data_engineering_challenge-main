from conftest import run_cli, open_duck


def test_asof_join_basic(tmp_repo, sample_trades_csv, sample_forecasts_csv):
    con = open_duck(tmp_repo["db_path"])
    # stage tiny fixtures
    con.execute(
        f"CREATE TABLE stg_trades AS SELECT * FROM read_csv_auto('{sample_trades_csv}', IGNORE_ERRORS=TRUE)"
    )
    con.execute(
        f"CREATE TABLE stg_forecasts AS SELECT * FROM read_csv_auto('{sample_forecasts_csv}', IGNORE_ERRORS=TRUE)"
    )
    # Close connection before CLI runs to avoid lock conflicts
    con.close()

    # run candidate join (form param is flexible)
    run_cli(["join_forecasts", "run", "--form", "long"], cwd=tmp_repo["workdir"])

    # Reopen connection for verification
    con = open_duck(tmp_repo["db_path"])
    # existence + minimal correctness
    tables = {r[0] for r in con.execute("SHOW TABLES").fetchall()}
    assert "trades_enriched" in tables

    df = con.execute("SELECT * FROM trades_enriched").fetchdf()
    assert len(df) >= 2, "Expected at least two enriched trades"
    # As-of rule: modified_ts <= execution_time__utc_
    assert (df["modified_ts"] <= df["execution_time__utc_"]).all()
    con.close()
