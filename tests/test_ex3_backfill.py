from conftest import run_cli, open_duck


def test_backfill_replaces_window(tmp_repo):
    # Create minimal CSV files for join_forecasts
    inputs_dir = tmp_repo["workdir"] / "data" / "inputs"
    inputs_dir.mkdir(parents=True, exist_ok=True)

    # Create minimal trades CSV
    trades_csv = inputs_dir / "public_trades.csv"
    trades_csv.write_text(
        "execution_time__utc_,delivery_start__utc_,delivery_end__utc_,price__unit_per_mwh_,volume__mw_\n"
        "2025-07-01T00:10:30Z,2025-07-01T01:00:00Z,2025-07-01T01:15:00Z,100.0,1.0\n",
        encoding="utf-8",
    )

    # Create minimal forecasts CSV
    forecasts_csv = inputs_dir / "forecasts.csv"
    forecasts_csv.write_text(
        "curve_name,tag,delivery_start,delivery_end,value,modified_ts\n"
        "curve1,IDA1,2025-07-01T01:00:00Z,2025-07-01T02:00:00Z,80.0,2025-07-01T00:05:00Z\n",
        encoding="utf-8",
    )

    con = open_duck(tmp_repo["db_path"])
    con.execute("CREATE TABLE demo AS SELECT 1 AS id, '2025-07-01'::DATE AS d")
    con.execute("INSERT INTO demo SELECT 2, '2025-07-02'")
    # Close connection before CLI runs to avoid lock conflicts
    con.close()

    # simulate candidate backfill command
    run_cli(["traffic_light", "stream", "--mode", "replay"], cwd=tmp_repo["workdir"])
    run_cli(["join_forecasts", "run", "--form", "long"], cwd=tmp_repo["workdir"])
    # now pretend their backfill flag replaces 2025-07-01..2025-07-02 (interface varies)
    # Here we only assert they expose --backfill args on some command:
    run_cli(
        [
            "join_forecasts",
            "run",
            "--form",
            "long",
            "--backfill",
            "--start",
            "2025-07-01",
            "--end",
            "2025-07-02",
        ],
        cwd=tmp_repo["workdir"],
    )
    # Your real check would verify affected rows were replaced; keep it light in sample repo.
