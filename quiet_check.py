"""False-alarm check on non-event days.

Scans every GKG file in the bucket outside the replay-event days, counts Taiwan
earthquake articles per 15-min file, and lists the files that would have fired a
GDELT-only alert (>= threshold). For each flagged day it asks USGS whether a real
earthquake (M>=4.0, within 400 km of Taiwan) happened, so a "hit" is not wrongly
called a false alarm.

Usage:
  python3 quiet_check.py                 # all quiet files in the bucket
  python3 quiet_check.py --max-files 500 # quick trial
"""
import argparse
import csv
import datetime as dt
import io
import json
import urllib.request
import zipfile
from collections import defaultdict

from event_detection import BUCKET, THEME_COL, LOC_COL, has_quake_theme, has_country

EVENT_DAYS = {"20240402", "20240403", "20250120", "20251227"}
THRESHOLDS = [1, 5, 10]
URL_COL = 4


def usgs_quakes(day):
    d0 = dt.datetime.strptime(day, "%Y%m%d")
    d1 = d0 + dt.timedelta(days=1)
    url = ("https://earthquake.usgs.gov/fdsnws/event/1/query?format=geojson&minmagnitude=4.0"
           "&latitude=23.7&longitude=121.0&maxradiuskm=400"
           f"&starttime={d0:%Y-%m-%dT%H:%M:%S}&endtime={d1:%Y-%m-%dT%H:%M:%S}")
    try:
        with urllib.request.urlopen(url, timeout=30) as r:
            feats = json.load(r)["features"]
        return [(f["properties"]["mag"],
                 dt.datetime.fromtimestamp(f["properties"]["time"] / 1000, dt.timezone.utc).strftime("%H:%M"),
                 f["properties"]["place"]) for f in feats]
    except Exception as e:
        return f"USGS query failed: {e}"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--max-files", type=int, default=0)
    a = ap.parse_args()
    from google.cloud import storage
    bucket = storage.Client().bucket(BUCKET)
    blobs = [b for b in bucket.list_blobs(prefix="raw/gkg/")
             if b.name.rsplit("/", 1)[1][:8] not in EVENT_DAYS and b.name.endswith(".zip")]
    blobs.sort(key=lambda b: b.name)
    if a.max_files:
        blobs = blobs[:a.max_files]
    days = sorted({b.name.rsplit("/", 1)[1][:8] for b in blobs})
    print(f"quiet files: {len(blobs)} across {len(days)} days: {days[0] if days else '-'} .. {days[-1] if days else '-'}")

    rows_out, flagged = [], []
    for i, b in enumerate(blobs, 1):
        stamp = b.name.rsplit("/", 1)[1].split(".")[0]
        z = zipfile.ZipFile(io.BytesIO(b.download_as_bytes()))
        text = z.read(z.namelist()[0]).decode("utf-8", "replace")
        n_tw, urls = 0, []
        for line in text.splitlines():
            r = line.split("\t")
            if len(r) > LOC_COL and r[THEME_COL] and has_quake_theme(r[THEME_COL]) \
                    and r[LOC_COL] and has_country(r[LOC_COL], "TW"):
                n_tw += 1
                if len(urls) < 3:
                    urls.append(r[URL_COL])
        rows_out.append((stamp, n_tw))
        if n_tw >= 1:
            flagged.append((stamp, n_tw, urls))
        if i % 200 == 0:
            print(f"  ...{i}/{len(blobs)} files")

    with open("quiet_curve.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["timestamp_utc", "quake_tw"])
        w.writerows(rows_out)

    print("\n== files that would fire a GDELT-only alert ==")
    for thr in THRESHOLDS:
        n = sum(1 for _, c in rows_out if c >= thr)
        print(f"  >= {thr:2d} Taiwan quake articles: {n} of {len(rows_out)} files")

    by_day = defaultdict(list)
    for s, c, u in flagged:
        by_day[s[:8]].append((s, c, u))
    for day in sorted(by_day):
        print(f"\n-- {day}: {len(by_day[day])} flagged file(s) --")
        for s, c, u in by_day[day]:
            print(f"  {s[8:12]} UTC  n={c}  {u[0] if u else ''}")
        print(f"  USGS M>=4.0 within 400 km of Taiwan that day: {usgs_quakes(day)}")


if __name__ == "__main__":
    main()
