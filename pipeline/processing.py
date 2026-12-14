"""Per-worker stream processing: dedupe (R1), traffic (R3), PRB (R7).

State is the set of clean readings, one per (cell, slot), so its size is bounded by
cells x intervals, never by the number of rows streamed. Because the clean readings
are kept, a batch of very late rows can be merged later without re-reading the feed.
"""
from collections import Counter

from .validation import RowError, parse_row


def traffic_delta(previous_counter, counter):
    """R3: first reading = 0; counter went down = restart, so volume = the reading."""
    if previous_counter is None:
        return 0
    return counter - previous_counter if counter >= previous_counter else counter


class ShardProcessor:
    def __init__(self, vendor_of, clean=None):
        self.vendor_of = vendor_of
        self.clean = clean if clean is not None else {}   # cell -> {slot: (seq, dl, prb, rrc, avail)}
        self.stats = Counter()

    def add_line(self, fields):
        """Returns 'new', 'replaced', 'kept' (older duplicate ignored) or None (rejected)."""
        self.stats["rows_read"] += 1
        try:
            seq, slot, cell, dl, prb, rrc, avail = parse_row(fields, self.vendor_of)
        except RowError as err:
            self.stats["rejected: " + str(err)] += 1
            return None
        readings = self.clean.setdefault(cell, {})
        old = readings.get(slot)
        if old is not None and old[0] >= seq:      # R1: highest ingest_seq wins
            self.stats["duplicates_seen"] += 1
            return "kept"
        readings[slot] = (seq, dl, prb, rrc, avail)
        if old is not None:
            self.stats["duplicates_seen"] += 1
            return "replaced"
        return "new"

    def add_batch(self, lines):
        outcomes = Counter()
        for line in lines:
            if line.strip():
                outcomes[self.add_line(line.rstrip("\r\n").split(","))] += 1
        return outcomes

    def result(self):
        """Walk each cell in time order: volumes (R3), PRB sums (R7), clean reading count."""
        slots, traffic, prb_sum, prb_count, clean_count = {}, 0, 0.0, 0, 0
        for cell, readings in self.clean.items():
            previous, out = None, {}
            for slot in sorted(readings):
                _seq, dl, prb, rrc, avail = readings[slot]
                volume = traffic_delta(previous, dl)
                previous = dl
                out[slot] = (volume, avail, rrc)
                traffic += volume
                clean_count += 1
                if prb is not None:
                    prb_sum += prb
                    prb_count += 1
            slots[cell] = out
        stats = Counter(self.stats)
        stats["clean_readings"] = clean_count
        return {"slots": slots, "stats": stats, "traffic_bytes": traffic,
                "prb_sum": prb_sum, "prb_count": prb_count, "clean": self.clean}