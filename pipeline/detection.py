"""Incidents (R4-R6) and sleeping cells. Works on clean per-cell slot data."""
import csv
from collections import defaultdict
from datetime import datetime, timedelta, timezone

SLOT_SECONDS = 300
DAY_SLOTS = 288
MIN_DOWN_RUN = 3                   # R5 (changed from 2 by the change request): 3+ down intervals in a row
SLEEP_MIN_RUN = 6                  # 30 minutes of silence in a row
SLEEP_BASELINE_BYTES = 20_000_000  # "normally busy" = >= 20 MB per interval at this time yesterday
IST = timezone(timedelta(hours=5, minutes=30))


def slot_iso(slot):
    return datetime.fromtimestamp(slot * SLOT_SECONDS, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def load_maintenance(path):
    """maintenance.csv is in IST, the KPI data is UTC. Returns [(ticket, site, start_slot, end_slot)] in UTC."""
    windows = []
    with open(path, newline="", encoding="utf-8") as f:
        for n, r in enumerate(csv.DictReader(f), start=2):
            try:
                start = datetime.strptime(r["start_ist"], "%Y-%m-%d %H:%M").replace(tzinfo=IST)
                end = datetime.strptime(r["end_ist"], "%Y-%m-%d %H:%M").replace(tzinfo=IST)
            except (KeyError, ValueError):
                raise ValueError(f"{path} line {n}: bad maintenance row")
            if end <= start:
                raise ValueError(f"{path} line {n}: window ends before it starts")
            windows.append((r["ticket"], r["site_id"],
                            int(start.timestamp()) // SLOT_SECONDS, int(end.timestamp()) // SLOT_SECONDS))
    return windows


def find_incidents(slots, site_of, windows):
    """Down = avail_sec 0 on a real row (a missing row breaks the run, R4).
    Per-cell runs >= MIN_DOWN_RUN -> merge overlapping runs on the same site (R5) -> planned check (R6)."""
    runs = defaultdict(list)   # site -> [[start, end_exclusive, {cells}]]
    for cell, readings in slots.items():
        down = sorted(s for s, (_v, avail, _r) in readings.items() if avail == 0)
        run_start = prev = None
        for s in down + [None]:
            if run_start is not None and (s is None or s != prev + 1):
                if prev - run_start + 1 >= MIN_DOWN_RUN:
                    runs[site_of[cell]].append([run_start, prev + 1, {cell}])
                run_start = None
            if s is not None and run_start is None:
                run_start = s
            prev = s
    incidents = []
    for site, items in runs.items():
        items.sort(key=lambda x: x[0])
        merged = [items[0]]
        for start, end, cells in items[1:]:
            if start < merged[-1][1]:            # shares an interval -> same incident
                merged[-1][1] = max(merged[-1][1], end)
                merged[-1][2] |= cells
            else:
                merged.append([start, end, cells])
        for start, end, cells in merged:
            ticket = next((t for t, s, a, b in windows if s == site and start >= a and end <= b), None)
            incidents.append({"site": site, "cells": sorted(cells), "start": slot_iso(start), "end": slot_iso(end),
                              "intervals": end - start, "planned": ticket is not None, "ticket": ticket})
    return sorted(incidents, key=lambda i: (i["start"], i["site"]))


def find_sleeping_cells(slots, decommissioned):
    """Available (avail 300), no traffic, no connections, while the same time yesterday was busy."""
    suspects = []
    for cell, readings in slots.items():
        if cell in decommissioned:
            continue
        flagged = []
        for s in sorted(readings):
            before = readings.get(s - DAY_SLOTS)
            vol, avail, rrc = readings[s]
            if before and before[0] >= SLEEP_BASELINE_BYTES and avail == 300 and vol == 0 and rrc == 0:
                flagged.append(s)
        runs, run = [], []
        for s in flagged + [None]:
            if run and (s is None or s != run[-1] + 1):
                if len(run) >= SLEEP_MIN_RUN:
                    runs.append(run)
                run = []
            if s is not None:
                run.append(s)
        if runs:
            suspects.append({"cell": cell, "runs": [{
                "start": slot_iso(r[0]), "end": slot_iso(r[-1] + 1), "intervals": len(r),
                "yesterday_avg_mb": round(sum(readings[s - DAY_SLOTS][0] for s in r) / len(r) / 1e6, 1),
                "today_mb": 0.0, "avail_sec": 300, "slots": r} for r in runs]})
    return sorted(suspects, key=lambda x: x["cell"])


def build_heatmap(slots, order, suspects):
    """One string per cell: . missing, U up, D down, Z flagged as sleeping."""
    all_slots = [s for r in slots.values() for s in r]
    if not all_slots:
        return {"start": None, "slot_minutes": 5, "cells": [], "rows": []}
    first, last = min(all_slots), max(all_slots)
    sleeping = {x["cell"]: {s for run in x["runs"] for s in run["slots"]} for x in suspects}
    rows = []
    for cell in order:
        readings, flagged, chars = slots.get(cell, {}), sleeping.get(cell, ()), []
        for s in range(first, last + 1):
            r = readings.get(s)
            chars.append("." if r is None else "Z" if s in flagged else "D" if r[1] == 0 else "U")
        rows.append("".join(chars))
    return {"start": slot_iso(first), "slot_minutes": 5, "cells": order, "rows": rows}


def build_report(result, cells, windows):
    slots = result["slots"]
    incidents = find_incidents(slots, cells["site_of"], windows)
    suspects = find_sleeping_cells(slots, cells["decommissioned"])
    prb_mean = result["prb_sum"] / result["prb_count"] if result["prb_count"] else None
    heatmap = build_heatmap(slots, cells["order"], suspects)
    for x in suspects:                       # slot lists were only needed for the heatmap
        for run in x["runs"]:
            del run["slots"]
    stats = result["stats"]
    return {
        "summary": {
            "clean_readings": stats["clean_readings"],
            "total_traffic_gb": round(result["traffic_bytes"] / 1e9, 2),
            "incidents_total": len(incidents),
            "unplanned_incidents": sum(1 for i in incidents if not i["planned"]),
            "mean_prb_pct": None if prb_mean is None else round(prb_mean, 2),
            "sleeping_cells": [x["cell"] for x in suspects],
        },
        "incidents": incidents, "sleeping": suspects, "heatmap": heatmap,
        "pipeline": {"perf": result["perf"], "stats": dict(stats)},
    }
