"""Replay feeder: copies GKG files from GCS into a local folder one at a time, unzipped,
to simulate 15-minute arrival for the Spark streaming job.

Spark's file source cannot read .zip, so each file is unzipped here. It is written under a
hidden temp name and renamed, so Spark never sees a half-written file.

Usage (UTC YYYYMMDDHHMMSS, 15-minute grid):
  python3 stream_feeder.py --start 20240402230000 --end 20240403060000 --delay 3
"""
import argparse
import datetime as dt
import io
import os
import time
import zipfile

BUCKET = "scalable-gdelt-raw-1"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", required=True)
    ap.add_argument("--end", required=True)
    ap.add_argument("--delay", type=float, default=3.0, help="seconds between files")
    ap.add_argument("--out", default="data/stream_in")
    a = ap.parse_args()
    from google.cloud import storage
    bucket = storage.Client().bucket(BUCKET)
    os.makedirs(a.out, exist_ok=True)

    t = dt.datetime.strptime(a.start, "%Y%m%d%H%M%S")
    end = dt.datetime.strptime(a.end, "%Y%m%d%H%M%S")
    n = 0
    while t <= end:
        stamp = t.strftime("%Y%m%d%H%M%S")
        blob = bucket.blob(f"raw/gkg/{stamp}.gkg.csv.zip")
        if blob.exists():
            z = zipfile.ZipFile(io.BytesIO(blob.download_as_bytes()))
            data = z.read(z.namelist()[0])
            tmp = os.path.join(a.out, f".{stamp}.tmp")
            with open(tmp, "wb") as f:
                f.write(data)
            os.replace(tmp, os.path.join(a.out, f"{stamp}.gkg.csv"))
            n += 1
            print(f"[feed] {stamp}  ({len(data)//1024} KB)")
            time.sleep(a.delay)
        else:
            print(f"[feed] {stamp}  missing in bucket, skipped")
        t += dt.timedelta(minutes=15)
    print(f"[feed] done: {n} files")


if __name__ == "__main__":
    main()
