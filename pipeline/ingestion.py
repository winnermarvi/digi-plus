"""Streams kpi_5min.csv line by line to N worker processes, then runs detection.

Run from the repo root:  python -m pipeline.ingestion --workers 4
"""
import argparse
import csv
import json
import multiprocessing as mp
import pickle
import sys
import time
import zlib
from collections import Counter

from .detection import build_report, load_maintenance
from .processing import ShardProcessor

EXPECTED_HEADER = "ingest_seq,ts,cell_id,dl_bytes_total,prb_util,rrc_conn,drop_calls,call_attempts,avail_sec"


def load_cells(path):
    with open(path, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    if not rows or not {"cell_id", "site_id", "vendor", "status"} <= set(rows[0]):
        raise ValueError(f"{path}: missing or malformed cells file")
    return {
        "order": [r["cell_id"] for r in rows],
        "vendor_of": {r["cell_id"]: r["vendor"] for r in rows},
        "site_of": {r["cell_id"]: r["site_id"] for r in rows},
        "decommissioned": {r["cell_id"] for r in rows if r["status"] == "decommissioned"},
    }


def route(line, workers):
    """Same site -> same worker (incidents are per site). A broken line goes to worker 0, which rejects it."""
    parts = line.split(",", 3)
    if len(parts) < 3:
        return 0
    return zlib.crc32(parts[2].rsplit("-", 1)[0].encode()) % workers


def worker_main(in_queue, out_queue, vendor_of):
    shard = ShardProcessor(vendor_of)
    while True:
        batch = in_queue.get()
        if batch is None:
            break
        shard.add_batch(batch)
    out_queue.put(shard.result())


def run_pipeline(kpi_path, vendor_of, workers=1, batch_size=2000):
    in_queues = [mp.Queue(maxsize=50) for _ in range(workers)]
    out_queue = mp.Queue()
    procs = [mp.Process(target=worker_main, args=(q, out_queue, vendor_of)) for q in in_queues]
    started = time.perf_counter()
    for p in procs:
        p.start()
    batches = [[] for _ in range(workers)]
    try:
        with open(kpi_path, encoding="utf-8", newline="") as f:   # file is read line by line
            if f.readline().strip() != EXPECTED_HEADER:
                raise ValueError(f"{kpi_path}: unexpected or missing header row")
            for line in f:
                i = route(line, workers)
                batches[i].append(line)
                if len(batches[i]) >= batch_size:
                    in_queues[i].put(batches[i])
                    batches[i] = []
    except (OSError, ValueError):
        for p in procs:
            p.terminate()
        raise
    for i, q in enumerate(in_queues):
        if batches[i]:
            q.put(batches[i])
        q.put(None)
    results = [out_queue.get() for _ in procs]
    for p in procs:
        p.join()
    elapsed = time.perf_counter() - started
    merged = {"slots": {}, "clean": {}, "stats": Counter(), "traffic_bytes": 0, "prb_sum": 0.0, "prb_count": 0}
    for r in results:
        merged["slots"].update(r["slots"])   # cells never overlap between workers
        merged["clean"].update(r["clean"])
        merged["stats"].update(r["stats"])
        for key in ("traffic_bytes", "prb_sum", "prb_count"):
            merged[key] += r[key]
    rows = merged["stats"]["rows_read"]
    merged["perf"] = {"mode": "full feed", "workers": workers, "seconds": round(elapsed, 3),
                      "rows_per_second": round(rows / elapsed) if elapsed else 0}
    return merged


def apply_late(late_path, snapshot_path, vendor_of):
    """Merge a late file into the saved clean readings. Only the late file is read."""
    try:
        with open(snapshot_path, "rb") as f:
            clean = pickle.load(f)
    except FileNotFoundError:
        raise ValueError(f"{snapshot_path} not found: run the full pipeline once first (without --late)")
    started = time.perf_counter()
    shard = ShardProcessor(vendor_of, clean)
    with open(late_path, encoding="utf-8", newline="") as f:
        if f.readline().strip() != EXPECTED_HEADER:
            raise ValueError(f"{late_path}: unexpected or missing header row")
        outcomes = shard.add_batch(f)
    result = shard.result()
    elapsed = time.perf_counter() - started
    rows = shard.stats["rows_read"]
    result["perf"] = {"mode": "late merge", "workers": 1, "seconds": round(elapsed, 3),
                      "rows_per_second": round(rows / elapsed) if elapsed else 0}
    print("late rows:", {str(k): v for k, v in outcomes.items()}, "(new = filled a gap)")
    return result


def main(argv=None):
    ap = argparse.ArgumentParser(description="Stream KPI rows, compute answers, write results.json")
    ap.add_argument("--kpi", default="data/kpi_5min.csv")
    ap.add_argument("--cells", default="data/cells.csv")
    ap.add_argument("--maintenance", default="data/maintenance.csv")
    ap.add_argument("--out", default="data/results.json")
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--snapshot", default="data/snapshot.pkl", help="clean readings, saved so late rows need no re-read")
    ap.add_argument("--late", help="late rows file to merge into the snapshot (skips re-reading the main feed)")
    args = ap.parse_args(argv)
    if args.workers < 1:
        sys.exit("error: --workers must be >= 1")
    try:
        cells = load_cells(args.cells)
        windows = load_maintenance(args.maintenance)
        if args.late:
            result = apply_late(args.late, args.snapshot, cells["vendor_of"])
        else:
            result = run_pipeline(args.kpi, cells["vendor_of"], args.workers)
        with open(args.snapshot, "wb") as f:
            pickle.dump(result["clean"], f)
    except (OSError, ValueError) as err:
        sys.exit(f"error: {err}")
    report = build_report(result, cells, windows)
    with open(args.out, "w", encoding="utf-8") as f:
        json.dump(report, f)
    print(json.dumps({"summary": report["summary"], "perf": report["pipeline"]["perf"]}, indent=2))
    print("rejected rows:", dict((k, v) for k, v in result["stats"].items() if k.startswith("rejected")) or "none")


if __name__ == "__main__":
    main()