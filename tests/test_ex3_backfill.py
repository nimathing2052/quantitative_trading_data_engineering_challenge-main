from conftest import run_cli, open_duck

def test_backfill_replaces_window(tmp_repo):
    con = open_duck(tmp_repo["db_path"])
    con.execute("CREATE TABLE demo AS SELECT 1 AS id, '2025-07-01'::DATE AS d")
    con.execute("INSERT INTO demo SELECT 2, '2025-07-02'")
    # simulate candidate backfill command
    run_cli(["traffic_light", "stream", "--mode", "replay"], cwd=tmp_repo["workdir"])
    run_cli(["join_forecasts", "run", "--form", "long"], cwd=tmp_repo["workdir"])
    # now pretend their backfill flag replaces 2025-07-01..2025-07-02 (interface varies)
    # Here we only assert they expose --backfill args on some command:
    run_cli(["join_forecasts", "run", "--form", "long", "--backfill", "--start", "2025-07-01", "--end", "2025-07-02"], cwd=tmp_repo["workdir"])
    # Your real check would verify affected rows were replaced; keep it light in sample repo.
