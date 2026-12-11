"""When does GDELT first show a Taiwan earthquake story, relative to the USGS origin time?

For each replay event it counts, per 15-minute GKG file, articles tagged with an
earthquake theme and a Taiwan location (country code TW). Then it reports the first file
that reaches a threshold and the minutes after the earthquake, and the lead time of a
USGS-triggered alert over that GDELT-only detection for assumed USGS latencies.

Assumption: a file stamped HH:MM is usable at HH:MM.

Usage:
  python3 event_detection.py            # all events
  python3 event_detection.py --event E6
"""
import argparse
import csv
import datetime as dt
import io
import zipfile

BUCKET = "scalable-gdelt-raw-1"
THEME_COL, LOC_COL = 8, 10
QUAKE_WORDS = ("EARTHQUAKE", "AFTERSHOCK", "TREMOR", "TEMBLOR", "RICHTER")
# event id -> (USGS origin time UTC, GKG file-name prefixes to read)
EVENTS = {
    "E1": ("2024-04-02T23:58:12", ["20240402", "20240403"]),
    "E6": ("2025-01-20T16:17:00", ["20250120"]),   # USGS gives minute resolution here
    "E8": ("2025-12-27T15:05:00", ["20251227"]),   # USGS gives minute resolution here
}
THRESHOLDS = [1, 5, 10]
LATENCIES_MIN = [5, 10, 20]


def has_quake_theme(cell):
    return any(w in tok.split(",")[0] for tok in cell.split(";") for w in QUAKE_WORDS)


def has_country(cell, code):
    for loc in cell.split(";"):
        parts = loc.split("#")
        if len(parts) > 2 and parts[2] == code:
            return True
    return False


def first_cross(series, origin, threshold):
    """series: list of (timestamp, count) sorted by time. First entry after origin >= threshold."""
    for ts, n in series:
        if ts > origin and n >= threshold:
            return ts, (ts - origin).total_seconds() / 60.0
    return None, None


def read_counts(bucket, prefixes):
    blobs = []
    for p in prefixes:
        blobs += list(bucket.list_blobs(prefix=f"raw/gkg/{p}"))
    blobs.sort(key=lambda b: b.name)
    out = []
    for b in blobs:
        stamp = b.name.rsplit("/", 1)[1].split(".")[0]
        ts = dt.datetime.strptime(stamp, "%Y%m%d%H%M%S")
        z = zipfile.ZipFile(io.BytesIO(b.download_as_bytes()))
        text = z.read(z.namelist()[0]).decode("utf-8", "replace")
        rows = n_q = n_tw = 0
        for line in text.splitlines():
            r = line.split("\t")
            if len(r) <= LOC_COL:
                continue
            rows += 1
            if r[THEME_COL] and has_quake_theme(r[THEME_COL]):
                n_q += 1
                if r[LOC_COL] and has_country(r[LOC_COL], "TW"):
                    n_tw += 1
        out.append((ts, rows, n_q, n_tw))
    return out


def run_event(bucket, eid):
    origin_s, prefixes = EVENTS[eid]
    origin = dt.datetime.fromisoformat(origin_s)
    data = read_counts(bucket, prefixes)
    if not data:
        print(f"{eid}: no GKG files found for {prefixes}")
        return
    with open(f"event_curve_{eid}.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["timestamp_utc", "rows", "quake_rows", "quake_tw"])
        for ts, rows, q, tw in data:
            w.writerow([ts.strftime("%Y%m%d%H%M%S"), rows, q, tw])
    before = [tw for ts, _, _, tw in data if ts <= origin]
    print(f"\n=== {eid}: USGS origin {origin_s} UTC; files {data[0][0]:%H:%M}-{data[-1][0]:%H:%M} ===")
    print(f"files before origin: {len(before)}; Taiwan quake articles before origin: {before}")
    series = [(ts, tw) for ts, _, _, tw in data]
    for thr in THRESHOLDS:
        ts, mins = first_cross(series, origin, thr)
        if ts is None:
            print(f"  >= {thr:2d} Taiwan quake articles: never in this window")
            continue
        leads = ", ".join(f"L={L}: {mins - L:5.1f} min" for L in LATENCIES_MIN)
        print(f"  >= {thr:2d} Taiwan quake articles: file {ts:%H:%M} UTC = {mins:5.1f} min after origin | "
              f"lead of USGS alert over this -> {leads}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--event", choices=sorted(EVENTS))
    a = ap.parse_args()
    from google.cloud import storage
    bucket = storage.Client().bucket(BUCKET)
    for eid in ([a.event] if a.event else sorted(EVENTS)):
        run_event(bucket, eid)


if __name__ == "__main__":
    main()
