"""GDELT 2.0 poller: copies 15-minute files (events, mentions, gkg) to GCS.

Idempotent: a file already in the bucket is skipped, so re-running is safe.

Usage:
  python3 gdelt_poller.py                       # one pass: latest files + last 2 hours (catch-up)
  python3 gdelt_poller.py --loop                # repeat every 15 minutes
  python3 gdelt_poller.py --backfill 20240402000000 20240405234500   # a time window (UTC)

Setup (once):
  pip install google-cloud-storage
  gcloud auth application-default login      # already done
"""
import argparse
import datetime as dt
import time
import urllib.error
import urllib.request

BUCKET = "scalable-gdelt-raw-1"
BASE = "http://data.gdeltproject.org/gdeltv2/"
HEADERS = {"User-Agent": "gdelt-poller-class-project"}
FMT = "%Y%m%d%H%M%S"
# (name inside the file name, extension, folder under raw/)
KINDS = [("export", "CSV", "events"), ("mentions", "CSV", "mentions"), ("gkg", "csv", "gkg")]


def http_get(url):
    req = urllib.request.Request(url, headers=HEADERS)
    with urllib.request.urlopen(req, timeout=60) as r:
        return r.read()


def folder_for(fname):
    for name, _, folder in KINDS:
        if f".{name}." in fname:
            return folder
    raise ValueError(f"unknown GDELT file: {fname}")


def copy_url(bucket, url):
    """Copy one GDELT file to GCS. Returns 'ok', 'skip' or 'missing'."""
    fname = url.rsplit("/", 1)[1]
    blob = bucket.blob(f"raw/{folder_for(fname)}/{fname}")
    if blob.exists():
        return "skip"
    try:
        data = http_get(url)
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return "missing"
        raise
    blob.upload_from_string(data, content_type="application/zip")
    return "ok"


def urls_for(ts):
    stamp = ts.strftime(FMT)
    return [f"{BASE}{stamp}.{name}.{ext}.zip" for name, ext, _ in KINDS]


def quarter_hours(start, end):
    """Yield every 15-minute timestamp from start to end (inclusive)."""
    t = start.replace(second=0, microsecond=0)
    t -= dt.timedelta(minutes=t.minute % 15)
    while t <= end:
        yield t
        t += dt.timedelta(minutes=15)


def run_window(bucket, start, end, label):
    counts = {"ok": 0, "skip": 0, "missing": 0}
    for i, ts in enumerate(quarter_hours(start, end), 1):
        for url in urls_for(ts):
            counts[copy_url(bucket, url)] += 1
        if i % 96 == 0:  # about one day
            print(f"[{label}] through {ts:%Y-%m-%d %H:%M} UTC: {counts}", flush=True)
    print(f"[{label}] done: {counts}", flush=True)


def latest_ts():
    lines = http_get(BASE + "lastupdate.txt").decode().strip().splitlines()
    fname = lines[0].split()[-1].rsplit("/", 1)[1]
    return dt.datetime.strptime(fname.split(".")[0], FMT)


def one_pass(bucket, catchup_hours=2):
    end = latest_ts()
    start = end - dt.timedelta(hours=catchup_hours)
    run_window(bucket, start, end, "latest")


def sleep_until_next_quarter():
    now = dt.datetime.utcnow()
    nxt = now.replace(minute=0, second=0, microsecond=0) + dt.timedelta(
        minutes=((now.minute // 15) + 1) * 15, seconds=90)
    wait = max(30, (nxt - now).total_seconds())
    print(f"sleeping {int(wait)}s until {nxt:%H:%M:%S} UTC", flush=True)
    time.sleep(wait)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--loop", action="store_true")
    ap.add_argument("--backfill", nargs=2, metavar=("START", "END"),
                    help="UTC timestamps YYYYMMDDHHMMSS")
    args = ap.parse_args()

    from google.cloud import storage  # imported here so --help works without it
    bucket = storage.Client().bucket(BUCKET)

    if args.backfill:
        start = dt.datetime.strptime(args.backfill[0], FMT)
        end = dt.datetime.strptime(args.backfill[1], FMT)
        run_window(bucket, start, end, "backfill")
        return
    if args.loop:
        while True:
            try:
                one_pass(bucket)
            except Exception as e:  # keep the loop alive on network errors
                print(f"error: {e!r}", flush=True)
            sleep_until_next_quarter()
    else:
        one_pass(bucket)


if __name__ == "__main__":
    main()
