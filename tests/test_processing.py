"""Run from the repo root:  python -m pytest -q"""
import pytest

from pipeline.detection import DAY_SLOTS, find_incidents, find_sleeping_cells, load_maintenance
from pipeline.processing import ShardProcessor, traffic_delta
from pipeline.validation import RowError, normalise_prb, parse_row

VENDORS = {"S1-1": "ALPHA", "S1-2": "CHARLIE"}


def row(seq, ts, cell="S1-1", dl=100, prb="10", rrc=5, avail=300):
    return [str(seq), ts, cell, str(dl), prb, str(rrc), "0", "0", str(avail)]


def ts(minutes):
    return f"2026-12-07T{minutes // 60:02d}:{minutes % 60:02d}:00Z"


def run(rows):
    shard = ShardProcessor(VENDORS)
    for r in rows:
        shard.add_line(r)
    shard.flush()
    return shard


# ---- R3 traffic ----
def test_first_reading_counts_as_zero():
    assert traffic_delta(None, 500) == 0

def test_normal_difference():
    assert traffic_delta(100, 160) == 60

def test_restart_uses_reading_itself():
    assert traffic_delta(1000, 40) == 40

def test_equal_counter_is_zero_traffic_not_restart():
    assert traffic_delta(70, 70) == 0

def test_traffic_total_with_restart_and_gap():
    s = run([row(1, ts(0), dl=100), row(2, ts(5), dl=150), row(3, ts(20), dl=30)])  # gap, then restart
    assert s.traffic_bytes == 0 + 50 + 30


# ---- R1 duplicates, R2 late rows ----
def test_highest_ingest_seq_wins_regardless_of_arrival_order():
    s = run([row(9, ts(0), dl=999), row(5, ts(0), dl=111)])
    assert s.stats["clean_readings"] == 1 and s.slots["S1-1"][ts_slot(0)][0] == 0
    assert s.last_counter["S1-1"] == 999

def test_late_duplicate_inside_two_hours_still_replaces():
    rows = [row(1, ts(0), dl=100)] + [row(2 + i, ts(5 * (i + 1)), dl=100) for i in range(20)] + [row(99, ts(0), dl=777)]
    assert run(rows).last_counter["S1-1"] == 100  # later reading kept; slot 0 was replaced by seq 99
    assert run(rows).stats["duplicates_seen"] == 1

def test_row_after_window_is_rejected_not_crashing():
    shard = ShardProcessor(VENDORS)
    shard.add_batch([",".join(row(1, ts(0))) + "\n"])
    shard.add_batch([",".join(row(2 + i, ts(5 * (i + 1)))) + "\n" for i in range(30)])
    shard.add_batch([",".join(row(99, ts(0), dl=5)) + "\n"])
    assert shard.stats["rejected: later than 2h window"] == 1

def ts_slot(minutes):
    from pipeline.validation import parse_ts_to_slot
    return parse_ts_to_slot(ts(minutes))


# ---- R7 PRB ----
def test_prb_empty_is_left_out_of_mean():
    s = run([row(1, ts(0), prb="20"), row(2, ts(5), prb=""), row(3, ts(10), prb="40")])
    assert s.prb_count == 2 and s.prb_sum / s.prb_count == 30

def test_charlie_prb_fraction_is_scaled_to_percent():
    assert normalise_prb("CHARLIE", "0.495") == 49.5
    assert normalise_prb("ALPHA", "49.5") == 49.5

def test_out_of_range_prb_ignored():
    assert normalise_prb("ALPHA", "140") is None and normalise_prb("ALPHA", "abc") is None


# ---- validation / bad input ----
@pytest.mark.parametrize("fields,msg", [
    (["1", "x"], "column count"),
    (row(1, "2026-12-07 00:00", dl=1), "timestamp"),
    (row(1, ts(0), cell="NOPE-1"), "unknown cell"),
    (row(1, ts(0), dl="abc"), "non-numeric"),
    (row(1, ts(0), avail=301), "avail_sec"),
    (row(1, ts(3)), "5-minute"),
])
def test_bad_rows_raise_clear_errors(fields, msg):
    with pytest.raises(RowError, match=msg):
        parse_row(fields, VENDORS)

def test_empty_input_gives_empty_result():
    s = run([])
    assert s.result()["slots"] == {} and s.stats["clean_readings"] == 0


# ---- incidents ----
def readings(down_slots, cells=("S1-1",), total=40):
    return {c: {s: (10, 0 if s in down_slots else 300, 1) for s in range(total)} for c in cells}

SITE = {"S1-1": "S1", "S1-2": "S1", "S2-1": "S2"}

def test_single_down_interval_is_not_an_incident():
    assert find_incidents(readings({5}), SITE, []) == []

def test_two_in_a_row_is_an_incident_and_missing_row_is_not_down():
    assert len(find_incidents(readings({5, 6}), SITE, [])) == 1
    gap = readings({5, 7}); del gap["S1-1"][6]            # 5, (missing 6), 7 -> not consecutive
    assert find_incidents(gap, SITE, []) == []

def test_overlapping_cells_on_one_site_merge():
    inc = find_incidents(readings({5, 6, 7}, ("S1-1",)) | readings({7, 8}, ("S1-2",)), SITE, [])
    assert len(inc) == 1 and inc[0]["cells"] == ["S1-1", "S1-2"] and inc[0]["intervals"] == 4

def test_same_time_on_different_sites_stay_separate():
    both = readings({5, 6}, ("S1-1",)) | readings({5, 6}, ("S2-1",))
    assert len(find_incidents(both, SITE, [])) == 2

def test_planned_only_when_fully_inside_window():
    inside, partly = [("CHG-1", "S1", 4, 10)], [("CHG-1", "S1", 6, 10)]
    assert find_incidents(readings({5, 6}), SITE, inside)[0]["planned"] is True
    assert find_incidents(readings({5, 6}), SITE, partly)[0]["planned"] is False
    assert find_incidents(readings({5, 6}), SITE, [("CHG-2", "S2", 0, 99)])[0]["planned"] is False

def test_maintenance_converted_from_ist_to_utc(tmp_path):
    f = tmp_path / "m.csv"
    f.write_text("ticket,site_id,activity,start_ist,end_ist\nT1,S1,x,2026-12-08 02:00,2026-12-08 04:30\n")
    (_t, _s, start, end), = load_maintenance(str(f))
    from pipeline.detection import slot_iso
    assert slot_iso(start) == "2026-12-07T20:30:00Z" and slot_iso(end) == "2026-12-07T23:00:00Z"

def test_bad_maintenance_file_gives_clear_error(tmp_path):
    f = tmp_path / "m.csv"
    f.write_text("ticket,site_id,activity,start_ist,end_ist\nT1,S1,x,not-a-date,2026-12-08 04:30\n")
    with pytest.raises(ValueError, match="bad maintenance row"):
        load_maintenance(str(f))


# ---- sleeping cells ----
def two_days(day2):
    busy = {s: (50_000_000, 300, 9) for s in range(DAY_SLOTS)}
    return {**busy, **{DAY_SLOTS + s: day2(s) for s in range(DAY_SLOTS)}}

def test_cell_busy_yesterday_and_silent_today_is_flagged():
    quiet = lambda s: (0, 300, 0) if 100 <= s < 120 else (50_000_000, 300, 9)
    out = find_sleeping_cells({"S1-1": two_days(quiet)}, set())
    assert [x["cell"] for x in out] == ["S1-1"] and out[0]["runs"][0]["intervals"] == 20

def test_always_quiet_cell_is_not_flagged():
    slots = {s: (0, 300, 0) for s in range(2 * DAY_SLOTS)}
    assert find_sleeping_cells({"S1-1": slots}, set()) == []

def test_down_cell_and_decommissioned_cell_are_not_sleeping():
    down = lambda s: (0, 0, 0)
    assert find_sleeping_cells({"S1-1": two_days(down)}, set()) == []
    assert find_sleeping_cells({"S1-1": two_days(lambda s: (0, 300, 0))}, {"S1-1"}) == []

def test_short_quiet_spell_is_not_flagged():
    short = lambda s: (0, 300, 0) if 100 <= s < 103 else (50_000_000, 300, 9)
    assert find_sleeping_cells({"S1-1": two_days(short)}, set()) == []