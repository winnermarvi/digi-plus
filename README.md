RECEIPT: <paste your receipt here>

# NOC console: KPI pipeline

Streams `kpi_5min.csv` line by line to worker processes, cleans and aggregates it, detects incidents and sleeping cells, and shows the result in a small web console.

## Run

```
pip install -r requirements.txt
# put kpi_5min.csv, cells.csv, maintenance.csv in data/
python -m pipeline.ingestion --workers 4     # writes data/results.json, prints the answers
python -m api.main                           # console at http://127.0.0.1:5000
python -m pytest -q                          # tests
```

## What was wrong in the data dictionary
<fill in the exact dictionary line after comparing it with the data>
Observed: CHARLIE cells report `prb_util` as a 0-1 fraction (max 0.995); ALPHA and BRAVO use 0-100.
Data wins, so CHARLIE values are multiplied by 100 (`pipeline/validation.py`). Without this, mean PRB would be 32.65 instead of 42.08.

## Design notes
- Rows are routed by site to workers, because incident merging is per site.
- A slot is finalised only after the stream has moved more than 2 hours past it (R2), so a late duplicate with a higher `ingest_seq` still wins (R1).
- Maintenance windows are IST; KPI timestamps are UTC. Windows are converted to UTC.
- Incident = 2+ consecutive down rows on one cell; a missing row breaks the run. Overlapping incidents on one site merge. Planned = fully inside a window for that site.
- Sleeping cell = avail 300, zero bytes, zero connections for 30+ min where the same time yesterday carried at least 20 MB per interval. Always-quiet cells are therefore not flagged.

## Performance (rows per second)
| Workers | Rows/s |
|---|---|
| 1 | <measure on your machine> |
| 4 | <measure on your machine> |

## What was cut
No database, auth, websockets or charting library. Results are computed once into `data/results.json`.