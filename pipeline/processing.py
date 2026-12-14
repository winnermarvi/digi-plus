"""Per-worker stream processing: dedupe (R1), late rows (R2), traffic (R3), PRB (R7)."""
from collections import Counter

from .validation import RowError, parse_row

LATE_SLOTS = 24  # R2: a row arrives at most 2 hours (24 slots) after its interval


def traffic_delta(previous_counter, counter):
    """R3: first reading = 0; counter went down = restart, so volume = the reading."""
    if previous_counter is None:
        return 0
    return counter - previous_counter if counter >= previous_counter else counter


class ShardProcessor:
    """Owns all rows of the sites routed to one worker.

    A slot stays 'pending' until the stream has moved more than 2 hours past it,
    because a duplicate with a higher ingest_seq may still arrive. Then it is
    finalised in time order, so traffic diffs always use the true previous reading.
    """

    def __init__(self, vendor_of):
        self.vendor_of = vendor_of
        self.pending = {}         # cell -> {slot: (seq, dl, prb, rrc, avail)}
        self.last_counter = {}    # cell -> counter of previous finalised reading
        self.last_final = {}      # cell -> newest finalised slot
        self.slots = {}           # cell -> {slot: (volume, avail, rrc)}  (clean data)
        self.max_slot = None
        self.stats = Counter()
        self.traffic_bytes = 0
        self.prb_sum = 0.0
        self.prb_count = 0

    def add_line(self, fields):
        self.stats["rows_read"] += 1
        try:
            seq, slot, cell, dl, prb, rrc, avail = parse_row(fields, self.vendor_of)
        except RowError as err:
            self.stats["rejected: " + str(err)] += 1
            return
        if slot <= self.last_final.get(cell, -1):
            self.stats["rejected: later than 2h window"] += 1
            return
        buf = self.pending.setdefault(cell, {})
        old = buf.get(slot)
        if old is not None:
            self.stats["duplicates_seen"] += 1
            if old[0] >= seq:      # R1: highest ingest_seq wins
                return
        buf[slot] = (seq, dl, prb, rrc, avail)
        if self.max_slot is None or slot > self.max_slot:
            self.max_slot = slot

    def add_batch(self, lines):
        for line in lines:
            if line.strip():
                self.add_line(line.rstrip("\r\n").split(","))
        if self.max_slot is not None:
            self._finalise(self.max_slot - LATE_SLOTS)

    def flush(self):
        self._finalise(float("inf"))

    def _finalise(self, limit):
        for cell, buf in self.pending.items():
            for slot in sorted(s for s in buf if s < limit):
                self._commit(cell, slot, buf.pop(slot))

    def _commit(self, cell, slot, row):
        _seq, dl, prb, rrc, avail = row
        volume = traffic_delta(self.last_counter.get(cell), dl)
        self.last_counter[cell] = dl
        self.last_final[cell] = slot
        self.slots.setdefault(cell, {})[slot] = (volume, avail, rrc)
        self.traffic_bytes += volume
        self.stats["clean_readings"] += 1
        if prb is not None:
            self.prb_sum += prb
            self.prb_count += 1

    def result(self):
        return {"slots": self.slots, "stats": self.stats, "traffic_bytes": self.traffic_bytes,
                "prb_sum": self.prb_sum, "prb_count": self.prb_count}