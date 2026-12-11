"""Earthquake coverage over time from GKG files stored in GCS (first EDA figure).

For every 15-minute GKG file it counts
  rows        : all articles
  quake_rows  : articles tagged with an earthquake-family theme
  quake_tw    : quake_rows that also have a Taiwan location (country code TW)
Writes quake_curve.csv and, if matplotlib is installed, quake_curve.png.

Usage:
  python3 quake_curve.py 20240402 20240403
"""
import argparse
import csv
import io
import zipfile

from google.cloud import storage

BUCKET = "scalable-gdelt-raw-1"
THEME_COL = 8        # V2Themes   (confirmed from gkg_check.py output)
LOC_COL = 10         # V2Locations (type#name#country#adm1#adm2#lat#long#id#offset)
QUAKE_WORDS = ("EARTHQUAKE", "AFTERSHOCK", "TREMOR", "TEMBLOR", "RICHTER")


def has_quake_theme(cell):
    for tok in cell.split(";"):
        name = tok.split(",")[0]
        if any(w in name for w in QUAKE_WORDS):
            return True
    return False


def has_country(cell, code):
    for loc in cell.split(";"):
        parts = loc.split("#")
        if len(parts) > 2 and parts[2] == code:
            return True
    return False


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("prefixes", nargs="+")
    args = ap.parse_args()

    bucket = storage.Client().bucket(BUCKET)
    blobs = []
    for p in args.prefixes:
        blobs += list(bucket.list_blobs(prefix=f"raw/gkg/{p}"))
    blobs.sort(key=lambda b: b.name)

    out = []
    for b in blobs:
        ts = b.name.rsplit("/", 1)[1].split(".")[0]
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
        print(f"{ts}  rows={rows:5d}  quake={n_q:4d}  quake_TW={n_tw:4d}", flush=True)

    with open("quake_curve.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["timestamp_utc", "rows", "quake_rows", "quake_tw"])
        w.writerows(out)
    print("wrote quake_curve.csv")

    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        print("matplotlib not installed; skipping the plot")
        return
    x = [o[0][8:12] for o in out]  # HHMM
    plt.figure(figsize=(10, 4))
    plt.plot(x, [o[2] for o in out], label="earthquake theme (all)")
    plt.plot(x, [o[3] for o in out], label="earthquake theme + Taiwan location")
    plt.xticks(range(0, len(x), 4), [x[i] for i in range(0, len(x), 4)], rotation=45)
    plt.ylabel("articles per 15-min GKG file")
    plt.xlabel("time (UTC, HHMM)")
    plt.legend()
    plt.tight_layout()
    plt.savefig("quake_curve.png", dpi=150)
    print("wrote quake_curve.png")


if __name__ == "__main__":
    main()
