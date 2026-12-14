"""Row validation: one raw CSV line (list of strings) -> clean tuple, or RowError."""
from datetime import datetime, timezone

SLOT_SECONDS = 300
# The data dictionary says PRB is 0-100 for everyone. The data disagrees:
# CHARLIE sends a 0-1 fraction. The data wins, so we scale these vendors by 100.
PRB_FRACTION_VENDORS = {"CHARLIE"}


class RowError(ValueError):
    """A raw row that cannot be trusted. The message is the reject reason."""


def parse_ts_to_slot(text):
    """'2026-12-07T00:05:00Z' (UTC) -> 5-minute slot number (epoch // 300)."""
    if len(text) != 20 or text[10] != "T" or text[-1] != "Z":
        raise RowError("bad timestamp format")
    try:
        epoch = int(datetime(int(text[0:4]), int(text[5:7]), int(text[8:10]),
                             int(text[11:13]), int(text[14:16]), int(text[17:19]),
                             tzinfo=timezone.utc).timestamp())
    except ValueError:
        raise RowError("bad timestamp value")
    if epoch % SLOT_SECONDS:
        raise RowError("timestamp not on a 5-minute boundary")
    return epoch // SLOT_SECONDS


def normalise_prb(vendor, text):
    """Returns PRB as 0-100, or None when empty/invalid (R7: left out of the mean)."""
    if text == "":
        return None
    try:
        value = float(text)
    except ValueError:
        return None
    if vendor in PRB_FRACTION_VENDORS:
        value = round(value * 100, 6)
    return value if 0 <= value <= 100 else None


def parse_row(fields, vendor_of):
    """-> (ingest_seq, slot, cell_id, dl_bytes_total, prb or None, rrc_conn, avail_sec)."""
    if len(fields) != 9:
        raise RowError("wrong column count")
    seq, ts, cell, dl, prb, rrc, _drops, _attempts, avail = fields
    vendor = vendor_of.get(cell)
    if vendor is None:
        raise RowError("unknown cell_id")
    try:
        seq, dl, rrc, avail = int(seq), int(dl), int(rrc), int(avail)
    except ValueError:
        raise RowError("non-numeric field")
    if dl < 0 or rrc < 0:
        raise RowError("negative counter")
    if not 0 <= avail <= 300:
        raise RowError("avail_sec outside 0-300")
    return seq, parse_ts_to_slot(ts), cell, dl, normalise_prb(vendor, prb), rrc, avail