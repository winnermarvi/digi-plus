RECEIPT: DGP1.eyJ2IjoxLCJyIjoiMjMyMDkwIiwibiI6IldJTk5FUiBNQVJWSSIsInMiOjE3OTcyMjczMTIwMDcsImEiOnsiYTEiOiIyNzI0NjYiLCJhMiI6IjY5MDA2Ljg5IiwiYTMiOiIxOCIsImE0IjoiNDIuMDgiLCJhNSI6Ik1IMzY0NS0yLCBNSDM3NjItMSwgTUg1NDM5LTMsIE1INzU3Ni0zLCBNSDc4NDQtMywgTUg4NjA5LTEiLCJhNiI6IjY5MDAuMzkiLCJhNyI6IjE0In0sInQiOnsiYTEiOls0MDY4NDg1LDQwNzE5OTZdLCJhMiI6WzQwNzc1NTUsNDA5NTY5N10sImEzIjpbNDEwMjc4OCw0MTAzMDAyXSwiYTQiOls0MTA4NjUyLDQxMTA4OTNdLCJhNSI6WzQxMjQ3MTAsNDEyNDcxMF0sImE2IjpbNTEzODY1OCw1MTQzNTQyXSwiYTciOls1MTQ3NDMzLDUxNDc2MjFdfSwiY3IiOjQyNjE2MDUsImciOjUxOTY4MTF9.v22ck9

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
- Workers keep one clean reading per (cell, interval), highest `ingest_seq` winning (R1). Memory is bounded by cells x intervals, not by file size. Traffic (R3) is computed from each cell's readings in time order once the stream ends.
- Maintenance windows are IST; KPI timestamps are UTC. Windows are converted to UTC.
- Incident = 3+ consecutive down rows on one cell; a missing row breaks the run. Overlapping incidents on one site merge. Planned = fully inside a window for that site.
- Sleeping cell = avail 300, zero bytes, zero connections for 30+ min where the same time yesterday carried at least 20 MB per interval. Always-quiet cells are therefore not flagged.

## Change request (late rows + 3-interval rule)
- `python -m pipeline.ingestion` saves `data/snapshot.pkl` (the clean readings). `python -m pipeline.ingestion --late data/kpi_late.csv` loads it and merges only the late file (R1 still applies), so the main feed is not re-read. It recomputes traffic, so filled gaps correct the neighbouring volumes.
- Late file: 103 rows, 78 filled gaps, 25 replaced readings.
- Incident threshold is `MIN_DOWN_RUN = 3` in `pipeline/detection.py`.
- Results after the change: A6 = 69009.39 GB, A7 = 14 unplanned incidents.

## Performance (rows per second)
| Workers | Rows/s |
|---|---|
| 1 | <measure on your machine> |
| 4 | <measure on your machine> |

## What was cut
No database, auth, websockets or charting library. Results are computed once into `data/results.json`.