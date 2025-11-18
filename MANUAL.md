# 🧭 FlexPower Data Engineering Challenge — Manual

Please fill in this short manual to help us understand how to run and evaluate your solution.

---

## 👤 Candidate Information

| Field | Your Input |
|-------|-------------|
| Name |  |
| Email |  |
| Date of submission |  |

---

## ⚙️ Environment Setup

### Python version
(Example: 3.11.8)

### How to install dependencies
```
pip install -r requirements.txt
```

### Any additional setup
(e.g. environment variables, local configs, extra data files, etc.)

---

## 🚀 How to Run

### Exercise 1 — Traffic Light
Example:
```
python -m challenge.cli traffic_light stream --mode replay --speed 10x
python -m challenge.cli traffic_light chart
```

### Exercise 2 — Rolling Join
Example:
```
python -m challenge.cli join_forecasts run --form long
```

### Exercise 3 — Backfill
Example:
```
python -m challenge.cli join_forecasts run --backfill --start 2025-07-01 --end 2025-07-07
```

---

## 🧪 Tests

How to run tests:
```
pytest -q
```

(Optional: mention specific test files or coverage)

---

## 📊 Outputs

Where to find generated results:
```
data/outputs/
```

List any files or charts you produced:
- `traffic_light_timeseries.png`
- `trades_enriched.duckdb`
- etc.

---

## 🧩 Design Notes

Briefly summarize key choices or assumptions you made:
- Data model
- Handling of granularity mismatches
- As-of join logic
- Any creative improvements

---

## 💡 Additional Comments

Anything else you’d like us to know about your approach.

---

© 2025 FlexPower GmbH — For evaluation purposes only.
