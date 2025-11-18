# FlexPower - Quantitative Trading - Data Engineering Challenge

Welcome to the **FlexPower - Quantitative Trading - Data Engineering Challenge** 👋  
This assignment is designed to evaluate how you think about **data quality**, **time handling**, **SQL modeling**, and **system design** — not how many frameworks you know.

We’re interested in **clarity, maintainability, and correctness**, not clever hacks.  
You can complete everything **locally** using **Python** and **DuckDB** — no credentials or cloud setup required.

---

## 🧰 Environment setup

### Requirements

- Python 3.11+
- Install dependencies:
  ```bash
  pip install -r requirements.txt
  ```
- Initialize pre-commit hooks:
  ```bash
  pre-commit install
  ```
- Run tests:
  ```bash
  pytest -q
  ```

### Add src to PYTHONPATH (so `python -m challenge.cli` works)

**Windows (PowerShell):**
```powershell
$env:PYTHONPATH="src"
```

**macOS / Linux (bash/zsh):**
```bash
export PYTHONPATH=src
```

### Included tools

- **DuckDB** – in-process analytical SQL database (a local “BigQuery”)
- **Pandera** – data contracts for Pandas DataFrames
- **Typer** – command-line interface framework
- **pytest** – testing framework
- **black + ruff** – code formatting and linting

---

## 📦 Download sample data

You’ll need the following synthetic datasets for **Exercise 2 and beyond**:

- [Download public_trades.zip (4.44 MB)](https://flexpowerenergy-my.sharepoint.com/:u:/g/personal/mehlers_flex-power_energy/EQD8q0NjtgZLpOCVKyLi_fIB85kzcIh9GjfopcBfvIDz_A?e=wiw9vx)
- [Download forecasts.zip (833 MB)](https://flexpowerenergy-my.sharepoint.com/:u:/g/personal/mehlers_flex-power_energy/EUCwlP8T9uZIolwRWch9O5wBjSy_vgXR2VaRPMzdz8GIXg?e=8ktpzT)

Unzip them into the `data/inputs/` folder so your structure looks like this:

```bash
data/
├── inputs/
│   ├── public_trades.csv
│   └── forecasts.csv
├── warehouse/
└── outputs/
```

---

## 🧩 General instructions

- All code lives under `src/challenge/`.
- Provide clear **instructions on how to run your code** in your `MANUAL.md` file.  
  You may also expose helpful `--help` options in your CLI commands.
- Code should be **production-grade**: readable, modular, tested, and idempotent.
- Use **Pandera** to validate input/output data where appropriate.
- All data should flow through a **DuckDB** database at `data/warehouse/core.duckdb`.
- Use the **provided synthetic datasets** (see “📦 Download sample data” section).

---

## 📁 Paths & Artifacts

Your solution should use the following standard locations:

| Artifact | Expected Path | Notes |
|-----------|----------------|-------|
| DuckDB database | `data/warehouse/core.duckdb` | Central storage for all tables |
| Traffic-light chart | `data/outputs/traffic_light_timeseries.png` | Output of Exercise 1 |
| Other generated outputs | `data/outputs/` | Reports, metrics, plots, etc. |

These paths are expected by the automated verification step and ensure consistency across submissions.  
Use **repo-root relative paths** so your solution works regardless of where it’s run.

---

## 🗃️ Expected Tables in DuckDB

Your solution should create the following tables (names matter):

| Table | Description |
|--------|--------------|
| `traffic_light_raw` | Raw NRV traffic-light signal (Exercise 1) |
| `stg_trades` | Staged public trades (Exercise 2) |
| `stg_forecasts` | Staged forecasts (Exercise 2) |
| `trades_enriched` | Final joined output (long **or** wide acceptable) |

Optionally:
- `trades_enriched_long` – if you provide a separate long-format view

---

## ✅ Quick Self-Check

You can validate your setup and outputs at any time using:

```bash
python -m challenge.cli verify
```

This checks:
- The DuckDB file exists at `data/warehouse/core.duckdb`
- Expected tables are present
- `trade_sk` values are unique
- The as-of join looks consistent
- (Optional) The traffic-light chart exists and isn’t stale

---

## 🧮 Evaluation Criteria

Submissions will be evaluated **qualitatively** across all exercises.  
We’re not looking for the most complex or optimized solutions — instead, we want to understand **how you reason, structure, and build reliable data systems**.

We will look for:

- **Idempotent and reproducible processing**  
  Your code can run multiple times without duplicating, corrupting, or overwriting data unexpectedly.

- **Schema & typing discipline**  
  Column types and assumptions are explicit and consistent, ideally validated (e.g., using Pandera or similar).

- **Modeling and visualization clarity**  
  Results are logically correct and visualizations effectively communicate what’s happening in the data.

- **Logging, documentation & maintainability**  
  The code is easy to read, well-organized, and documented. Logs and comments make it simple to trace what’s happening.

- **Bonus creativity**  
  Optional: insightful analysis, efficient automation, or other thoughtful touches beyond the core requirements.

Each exercise will be judged along these dimensions, with an emphasis on **clarity, correctness, and professionalism** rather than completeness or complexity.

---

# Exercises

The challenge consists of **four exercises**, increasing in complexity.  
They build on each other but can also be solved independently.  
You don’t need to complete everything — we evaluate based on completion level and quality.

---

## 🟢 Exercise 1 — Stream Traffic Light Signal

**Goal:** Continuously ingest the **NRV traffic-light** signal from Netztransparenz ([link](https://www.netztransparenz.de/en/Balancing-Capacity/GCC-and-LFC-Area-balance/GCC-balance-traffic-light)) into a local DuckDB database and visualize it as a time series.

### Main Task

1. **Ingestion loop**
   - Poll the signal once per minute (or simulate via replay mode).
   - Write results to `traffic_light_raw(ts_utc, signal, scraped_at_utc, source)` in DuckDB.
   - Ensure **idempotency** (reruns don’t duplicate rows).
   - Log basic stats (rows ingested, last timestamp, etc.).
2. **Model table**
   - Derive a cleaned table `traffic_light_minute` with categorical `signal` and numeric `signal_score` (e.g., −2..+2).
3. **Visualization**
   - Produce a line or step plot of `signal_score` over time.
   - Save it as `data/outputs/traffic_light_timeseries.png`.
4. **Documentation**
   - Add a short “how to run” section to the README.

### Bonus Task

Compute and report the **average delay (seconds)** between the timestamp published by the TSO and the actual time when data became available (`scraped_at_utc`). Store this metric in `traffic_light_metrics(day_utc, avg_delay_s)` and mention it in your README.

**Implementation:** The delay metrics are automatically computed during ingestion and stored in the `traffic_light_metrics` table. The delay represents the time difference between when the signal was published (`ts_utc`) and when it was scraped/ingested (`scraped_at_utc`).

**Viewing Delay Metrics:**

```bash
# After running ingestion, query the metrics table
python -c "
import duckdb
con = duckdb.connect('data/warehouse/core.duckdb')
metrics = con.execute('SELECT * FROM traffic_light_metrics ORDER BY day_utc DESC').fetchdf()
print(metrics)
"
```

**Note:** In replay mode, delays will be large since historical data is being ingested with current timestamps. In live API mode, delays should be minimal (typically < 2 minutes as per the exercise requirements).

### Suggested CLI

```bash
python -m challenge.cli traffic_light stream --mode replay --speed 10x
python -m challenge.cli traffic_light chart
```

---

## 🟠 Exercise 2 — Rolling Join: Public Trades × Forecasts

**Goal:** Enrich each public trade with the **latest available forecasts** (wind, solar, demand, intraday auction, etc.) based on **as-of** versioning and **interval coverage**.

### Input Data

**Public trades**
```
execution_time__utc_, delivery_start__utc_, delivery_end__utc_, price__unit_per_mwh_, volume__mw_
```

**Forecasts (long format)**
```
curve_name, tag, delivery_start, delivery_end, value, modified_ts
```

**Complications**
- Public trade index may not be unique → create a stable `trade_sk` (hash).
- Forecasts vary in granularity (15m vs 60m).
- Forecasts have multiple tags (IDA1, IDA2, IDA3).
- Some forecasts update multiple times before delivery.

### Task

1. **Stage data** in DuckDB tables `stg_trades` and `stg_forecasts`.
2. **Normalize granularity**
   - Expand hourly forecasts to 4×15min intervals, or
   - Aggregate 15min forecasts to hourly (document your choice).
3. **Apply “as-of” rule**
   - For each trade, pick the **latest forecast** (`max(modified_ts) ≤ execution_time__utc_`)  
     covering its `delivery_start__utc_` → `delivery_end__utc_` interval.
4. **Output**
   - Produce an enriched table `trades_enriched` (either long or wide form).
5. **Tests**
   - Include deterministic tests verifying:
     - Correct as-of join logic
     - Proper granularity normalization
     - No duplicate trades

### Suggested CLI

```bash
python -m challenge.cli join_forecasts --long
# or
python -m challenge.cli join_forecasts --wide --tags IDA1,IDA2,IDA3
```

---

## 🔵 Exercise 3 — Backfill Mode

**Goal:** Implement a `--backfill` flag for your pipelines to recompute a bounded time window deterministically.

### Requirements

- Support:
  ```bash
  --start 2025-07-01 --end 2025-07-07 --backfill
  ```
- The run should **replace existing data** for that window and remain **idempotent**.

---

## 🔴 Exercise 4 — System Design & Ops

### A. Productionization Design Note

Write a **1–2 page markdown** file (`src/pipelines/exercise_lead_design.md`) describing how you’d run both pipelines in production on **BigQuery + object storage (S3/GCS)** orchestrated by **Airflow**.

Cover:
- Data model (raw → staging → core → marts)
- Partitioning & clustering
- Ingestion & idempotency
- Data contracts, CI/CD, schema evolution
- Observability & SLOs (freshness, availability)
- Cost/performance considerations
- Risks and tradeoffs
- (Optional) short Airflow DAG pseudocode

### B. Ops Readiness & CI Gates

Write a short **runbook** (`src/pipelines/exercise_lead_ops.md`) plus 1–2 **pytest-based checks** that simulate CI gates.

Include:
- Common incidents & playbooks (missing data, lag, schema errors)
- Late-data & backfill policy
- Two working tests, e.g.:
  - Idempotency: rerunning loader twice doesn’t double rows
  - Freshness/volume anomaly detection
- Concrete SLOs (e.g., P95 publish lag ≤ 2 min)

---

## 📦 Submission

Please submit your solution as a ZIP archive containing:
- All source code under `src/challenge/`
- Any generated artifacts (charts, reports) under `data/outputs/`
- A short `MANUAL.md` explaining how to run your solution

Do **not** include large input data files or virtual environments.

Before submitting, you can run a quick check:
```bash
python -m challenge.cli verify
```
to ensure your paths, tables, and outputs are in place.

---

## 💡 Tips

- Optimize for **clarity over cleverness**.
- If something is ambiguous, make a **reasonable assumption** and note it.
- You can simulate streaming with “replay mode” to avoid long waits.
- Focus on showing **solid data engineering fundamentals** — schema, time logic, idempotency.

---

### Good luck, and have fun! 🚀  
We’re looking forward to reading your code and thought process.

---

© 2025 FlexPower GmbH — For evaluation purposes only.  
Do not distribute, share, or reuse outside the scope of this hiring challenge.
