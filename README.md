# Həftə 4 — de-w4-M2026201163

```powershell
python mock_api_w4.py 2026201163
python src/pipeline.py --id 2026201163 --start 2026-11-01 --end 2026-11-07
python src/pipeline.py --id 2026201163 --start 2026-11-03 --end 2026-11-03
```

Idempotent SQLite DB: `gold.db`. Lag və nəticələr: `logs/pipeline.log`.
