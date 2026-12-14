RECEIPT: DGP1.eyJ2IjoxLCJyIjoiMjMyMDkwIiwibiI6IldJTk5FUiBNQVJWSSIsInMiOjE3OTcyMjczMTIwMDcsImEiOnsiYTEiOiIyNzI0NjYiLCJhMiI6IjY5MDA2Ljg5IiwiYTMiOiIxOCIsImE0IjoiNDIuMDgiLCJhNSI6Ik1IMzY0NS0yLCBNSDM3NjItMSwgTUg1NDM5LTMsIE1INzU3Ni0zLCBNSDc4NDQtMywgTUg4NjA5LTEiLCJhNiI6IjY5MDAuMzkiLCJhNyI6IjE0In0sInQiOnsiYTEiOls0MDY4NDg1LDQwNzE5OTZdLCJhMiI6WzQwNzc1NTUsNDA5NTY5N10sImEzIjpbNDEwMjc4OCw0MTAzMDAyXSwiYTQiOls0MTA4NjUyLDQxMTA4OTNdLCJhNSI6WzQxMjQ3MTAsNDEyNDcxMF0sImE2IjpbNTEzODY1OCw1MTQzNTQyXSwiYTciOls1MTQ3NDMzLDUxNDc2MjFdfSwiY3IiOjQyNjE2MDUsImciOjUxOTY4MTF9.v22ck9

RECEIPT: <paste your receipt here>

# Night Shift Handover: KPI pipeline and NOC console

A mobile network has 480 cells (antennas). Each cell sends one row of counters every 5 minutes, and we have 48 hours of rows (about 278,000), in arrival order, with duplicates and late rows.

This project:

1. **Streams** the feed row by row with several worker processes, without loading the file into memory.
2. **Cleans** it (duplicates, bad rows) and calculates total traffic and mean PRB.
3. **Detects** unplanned incidents and "sleeping cells" (healthy on paper, carrying nothing).
4. **Shows** the result in a web console for the next shift.

Python standard library only for the pipeline. Flask is used only for the API. No pandas or numpy.

---

## 1. Architecture

```
                    data/kpi_5min.csv  (read line by line)
                              |
                              v
                 +---------------------------+
                 |  MAIN PROCESS             |   pipeline/ingestion.py
                 |  reads a line, finds the  |
                 |  site, picks a worker     |
                 |  by hash(site) % N        |
                 +---------------------------+
                   |        |        |
              batches of 2000 lines per worker
                   |        |        |
                   v        v        v
              +--------+ +--------+ +--------+
              |worker 1| |worker 2| |worker N|   pipeline/processing.py
              | validate row        |            pipeline/validation.py
              | dedupe (R1)         |
              | keep clean readings |
              | traffic (R3), PRB (R7)
              +--------+ +--------+ +--------+
                   \        |        /
                    v       v       v
                 +---------------------------+
                 |  MERGE + DETECTION        |   pipeline/detection.py
                 |  incidents (R4-R6)        |
                 |  sleeping cells           |
                 |  heatmap data             |
                 +---------------------------+
                      |                |
                      v                v
          data/results.json     data/snapshot.pkl
          (what the web page    (clean readings, so late
           shows)                rows can be merged later)
                      |
                      v
                 +---------------------------+
                 |  FLASK API                |   api/main.py
                 |  4 JSON endpoints, every  |
                 |  one has handover_ref     |
                 +---------------------------+
                      |
                      v
                 +---------------------------+
                 |  CONSOLE (browser)        |   frontend/
                 +---------------------------+
```

### Folder structure

```
.
|-- pipeline/
|   |-- ingestion.py     Reads the file, splits work between workers, saves results. Command-line entry point.
|   |-- validation.py    Checks one raw row. Fixes the PRB scale (the dictionary bug).
|   |-- processing.py    One worker's logic: duplicates (R1), traffic (R3), PRB sums (R7).
|   `-- detection.py     Incidents (R4-R6), planned check, sleeping cells, heatmap data.
|-- api/main.py          Flask API and static file server. Adds handover_ref to every JSON response.
|-- frontend/            index.html, style.css, app.js (the console).
|-- tests/               test_processing.py (29 automatic tests).
|-- data/                Put the CSV files here. Output files are written here too.
|-- requirements.txt     flask, pytest
`-- README.md
```

### Why it is built this way

| Decision | Reason |
|---|---|
| Split work **by site**, not by cell | Incidents are merged per site, so one worker holds all 3 cells of a site and needs no help from other workers. |
| Keep **one clean reading per cell per interval** | Memory depends on cells x intervals (fixed), not on how many rows were streamed. It also lets late rows be merged later without re-reading the feed. |
| Compute traffic **after** all rows are in | A late or duplicate row can change which reading is "previous", so traffic is always worked out on each cell's final, time-ordered readings. |
| Standard library only | The brief says to stream the file. Plain loops and dicts are also easy to explain. |
| Results precomputed into `results.json` | The API stays tiny and fast. The web page never recomputes anything. |
| One helper adds `handover_ref` | `reply()` in `api/main.py` wraps every response, including errors, so the field cannot be forgotten. |

---

## 2. How to run (step by step)

Run every command from the repository root, the folder that directly contains `pipeline/`, `api/` and `data/`.
On Windows use `py` instead of `python` if `python` is not recognised.

**Step 1. Install**
```
pip install -r requirements.txt
```

**Step 2. Add the data.** Copy these files into `data/` (they are not committed):
```
data/kpi_5min.csv
data/cells.csv
data/maintenance.csv
data/kpi_late.csv        (only needed for the change request, step 4)
```

**Step 3. Run the full pipeline**
```
python -m pipeline.ingestion --workers 4
```
Reads the whole feed, prints the summary, and writes `data/results.json` and `data/snapshot.pkl`.

Options: `--workers N` (default 4), `--kpi`, `--cells`, `--maintenance`, `--out`, `--snapshot` (paths).

**Step 4. Merge the late rows** (change request). Run this after step 3:
```
python -m pipeline.ingestion --late data/kpi_late.csv
```
Loads the saved clean readings and processes only the late file. The main feed is not read again.

**Step 5. Start the console**
```
python -m api.main
```
Open http://127.0.0.1:5000

**Step 6. Run the tests**
```
python -m pytest -q
```

### API endpoints

| Endpoint | Returns |
|---|---|
| `GET /api/summary` | The headline numbers and pipeline run info |
| `GET /api/incidents` | `{"items": [...], "count": n}` |
| `GET /api/sleeping` | `{"items": [...], "count": n}` with evidence |
| `GET /api/heatmap` | One status string per cell across all 576 intervals |

Every response, including errors, contains `"handover_ref": "NOC-1047"`.
If `data/results.json` does not exist, the API answers with status 503 and a message telling you to run step 3.

---

## 3. What the pipeline does, in order

1. **Read.** `ingestion.py` opens the CSV, checks the header, and reads line by line. It sends each line to a worker chosen by the site id (batches of 2000 lines).
2. **Validate.** `validation.py` rejects rows with the wrong column count, non-numeric fields, an unknown cell, a bad timestamp, a timestamp not on a 5-minute boundary, or `avail_sec` outside 0 to 300. Each rejection is counted by reason. Nothing crashes.
3. **Fix PRB.** PRB for CHARLIE cells is multiplied by 100 (see section 4). Empty or out-of-range PRB values are left out of the average (R7).
4. **Remove duplicates (R1).** One reading per cell per interval. The highest `ingest_seq` wins, whatever order the rows arrived in.
5. **Calculate traffic (R3).** For each cell in time order: volume = this reading minus the previous reading. If the reading is lower, the cell restarted, so volume = the reading itself. A cell's first reading counts as zero. 1 GB = 1,000,000,000 bytes.
6. **Merge workers.** Sites never overlap between workers, so the results are simply combined.
7. **Detect incidents.** See section 5.
8. **Detect sleeping cells.** See section 5.
9. **Write results.** `results.json` for the web page and `snapshot.pkl` for later late-row merges.

---

## 4. What was wrong in the data dictionary

The dictionary says for `prb_util`: *"ALPHA and CHARLIE send a percentage. BRAVO sends a ratio from 0 to 1."*

The data says otherwise:

| Vendor | Maximum PRB seen | Meaning |
|---|---|---|
| ALPHA | 99.5 | percentage |
| BRAVO | 98.75 | percentage |
| CHARLIE | 0.995 | ratio from 0 to 1 |

So the dictionary names the wrong vendor: **CHARLIE** sends the ratio, not BRAVO. The data wins, so CHARLIE values are multiplied by 100 (`PRB_FRACTION_VENDORS` in `pipeline/validation.py`).
Effect: mean PRB is 42.08 % with the fix and would be 32.65 % without it.

---

## 5. Detection rules and assumptions

### Incidents (R4, R5, R6)
- A cell is **down** only when `avail_sec` is 0. A missing row is not down and breaks a run of down intervals.
- An **incident** is **3 or more** down intervals in a row on one cell (the threshold was 2 before the change request; it is `MIN_DOWN_RUN` in `pipeline/detection.py`).
- Incidents on the **same site** that overlap in time are merged into one.
- An incident is **planned** only if it falls fully inside an approved maintenance window for its site. All others are unplanned.
- Maintenance windows are in **IST (UTC+05:30)** and the KPI data is **UTC**, so windows are converted to UTC first.

Assumptions where the brief is not exact:
- An incident runs from the start of its first down interval to the end of its last one.
- "Overlap" means sharing at least one 5-minute interval on the same site.
- "Fully inside" means incident start >= window start and incident end <= window end.
- Decommissioned cells stop sending, so their silence is a missing row, not an outage.

### Sleeping cells (my own method)
A cell is a suspect when, for **6 or more intervals in a row (30 minutes)**, all of these hold:
1. `avail_sec` is 300 (it says it is fully available);
2. zero bytes of traffic in the interval;
3. zero connected users (`rrc_conn` = 0);
4. the **same time the day before** it carried at least 20 MB in that interval.

Rule 4 is what separates a sleeping cell from one that is simply quiet at that time every day. 75 cells in the data are always quiet and are correctly not flagged. Decommissioned cells are excluded. The console shows the silent period, yesterday's traffic, today's traffic and a mini timeline for each suspect.

---

## 6. Change request: late rows and a new incident rule

1. **Late file.** `kpi_late.csv` holds rows more than 2 hours late: 103 rows, of which 78 fill gaps and 25 replace readings already held (R1 still applies, so only higher `ingest_seq` wins). Filling a gap changes the "previous reading" of the next one, so traffic is recalculated per cell and not just added up. Only the 103 rows are read, using `snapshot.pkl`.
2. **New rule.** An incident now needs 3 down intervals in a row. This is the single constant `MIN_DOWN_RUN = 3`.

---

## 7. Results

| | Before the change | After the change |
|---|---|---|
| Clean readings | 272,466 | 272,544 |
| Total traffic | 69,006.89 GB | 69,009.39 GB |
| Unplanned incidents | 18 (rule: 2 in a row) | 14 (rule: 3 in a row, late rows applied) |
| Mean PRB | 42.08 % | 42.08 % |
| Sleeping cells | MH3645-2, MH3762-1, MH5439-3, MH7576-3, MH7844-3, MH8609-1 | same |

These were cross-checked with a separate plain in-memory script that reads the files directly and shares no code with the pipeline.

---

## 8. Performance (rows per second)

Measured with `python -m pipeline.ingestion --workers N` on the full feed (about 278,000 rows). Fill in your own machine's numbers:

| Workers | Rows per second | Machine |
|---|---|---|
| 1 | <fill in> | <CPU, cores> |
| 4 | <fill in> | <CPU, cores> |

Note: the main process still reads and splits every line itself, so extra workers help only up to the point where reading becomes the limit. A machine with fewer cores than workers will not speed up.

---

## 9. What was cut

- No database: results are computed once into `results.json`.
- No login, as the brief says.
- No live updates (websockets). The "live feed" is how the file is read.
- No charting library: the map is drawn on an HTML canvas.
- No machine learning for sleeping cells: one simple rule that can be explained in a sentence.

## 10. Known limits

- The PRB fix names the vendor (CHARLIE) in code. A more general version would detect it from the data.
- `snapshot.pkl` is a pickle file. That is fine for a local file this program wrote, but it should not be loaded from an untrusted source.
- Incident boundary readings (overlap and "fully inside") follow the assumptions in section 5.

## 11. Data files

The CSV files are generated per person and must not be committed. `.gitignore` excludes `data/*.csv`, `data/results.json` and `data/snapshot.pkl`.