"""Feeder: moves GKG files from GCS into the folder the Spark streaming job watches.

Spark's file source cannot read .zip, so each file is unzipped here. It is written under a
hidden temp name and renamed, so Spark never sees a half-written file.

Two modes (UTC YYYYMMDDHHMMSS stamps, 15-minute grid):

  Replay  copy a stored window, one file every --delay seconds (used for the earthquake demos):
    python3 stream_feeder.py --start 20240402230000 --end 20240403060000 --delay 3

  Live    follow the collector: whenever gdelt_poller.py puts a new file in the bucket, unzip it
          so the streaming job processes it as it arrives. --catchup N first feeds the latest
          N files that already exist, then it waits for new ones.
    python3 stream_feeder.py --live --catchup 4
"""
import argparse
import datetime as dt
import io
import os
import time
import zipfile

BUCKET = "scalable-gdelt-raw-1"


def stamp_of(name):
    return name.rsplit("/", 1)[-1][:14]


def write_unzipped(blob, out_dir, stamp):
    z = zipfile.ZipFile(io.BytesIO(blob.download_as_bytes()))
    data = z.read(z.namelist()[0])
    tmp = os.path.join(out_dir, f".{stamp}.tmp")
    with open(tmp, "wb") as f:
        f.write(data)
    os.replace(tmp, os.path.join(out_dir, f"{stamp}.gkg.csv"))
    return len(data)


def recent_stamps(bucket, now, days=2):
    """Stamps of GKG files stored for today and the previous day(s), sorted."""
    found = {}
    for i in range(days):
        day = (now - dt.timedelta(days=i)).strftime("%Y%m%d")
        for b in bucket.list_blobs(prefix=f"raw/gkg/{day}"):
            if b.name.endswith(".zip"):
                found[stamp_of(b.name)] = b
    return dict(sorted(found.items()))


def run_live(bucket, out_dir, catchup, poll, max_polls=None):
    fed = set()
    now = dt.datetime.now(dt.timezone.utc)
    existing = recent_stamps(bucket, now)
    # everything older than the catch-up window counts as already seen
    stamps = list(existing)
    fed.update(stamps[:-catchup] if catchup > 0 else stamps)
    print(f"[live] {len(existing)} files already in the bucket; catching up on {min(catchup, len(stamps))}; "
          f"then polling every {poll} s", flush=True)
    polls = 0
    while True:
        now = dt.datetime.now(dt.timezone.utc)
        for stamp, blob in recent_stamps(bucket, now).items():
            if stamp in fed:
                continue
            size = write_unzipped(blob, out_dir, stamp)
            fed.add(stamp)
            print(f"[live] {stamp}  fed ({size // 1024} KB) at {now:%H:%M:%S} UTC", flush=True)
        polls += 1
        if max_polls is not None and polls >= max_polls:
            return
        time.sleep(poll)


def run_replay(bucket, out_dir, start, end, delay):
    t = dt.datetime.strptime(start, "%Y%m%d%H%M%S")
    stop = dt.datetime.strptime(end, "%Y%m%d%H%M%S")
    n = 0
    while t <= stop:
        stamp = t.strftime("%Y%m%d%H%M%S")
        blob = bucket.blob(f"raw/gkg/{stamp}.gkg.csv.zip")
        if blob.exists():
            size = write_unzipped(blob, out_dir, stamp)
            n += 1
            print(f"[feed] {stamp}  ({size // 1024} KB)")
            time.sleep(delay)
        else:
            print(f"[feed] {stamp}  missing in bucket, skipped")
        t += dt.timedelta(minutes=15)
    print(f"[feed] done: {n} files")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--live", action="store_true", help="follow new files from the collector")
    ap.add_argument("--catchup", type=int, default=0, help="live: feed the latest N existing files first")
    ap.add_argument("--poll", type=int, default=30, help="live: seconds between bucket checks")
    ap.add_argument("--start")
    ap.add_argument("--end")
    ap.add_argument("--delay", type=float, default=3.0, help="replay: seconds between files")
    ap.add_argument("--out", default="data/stream_in")
    a = ap.parse_args()
    if not a.live and not (a.start and a.end):
        ap.error("replay mode needs --start and --end (or use --live)")
    from google.cloud import storage
    bucket = storage.Client().bucket(BUCKET)
    os.makedirs(a.out, exist_ok=True)
    if a.live:
        run_live(bucket, a.out, a.catchup, a.poll)
    else:
        run_replay(bucket, a.out, a.start, a.end, a.delay)


if __name__ == "__main__":
    main()
