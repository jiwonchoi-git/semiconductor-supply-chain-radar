"""EDA of the GKG data: shape, distributions, missing values, outliers, surprises.

Reads a sample of GKG files (every Nth 15-minute file) from GCS or a local folder and writes
  eda_summary.txt, eda_files.csv, and four figures:
  eda_coverage.png   files collected per day vs the 96 expected
  eda_rows_hour.png  articles per file by hour of day (UTC)
  eda_loctypes.png   location types in all articles / in quake articles
  eda_events.png     Taiwan quake article counts after each replayed earthquake (needs event_curve_*.csv)

Usage:
  python3 eda_gkg.py --every 4                       # GCS, hourly sample (a few minutes)
  python3 eda_gkg.py --source local --dir data/gkg_zip --every 1
"""
import argparse
import collections
import csv
import datetime as dt
import io
import os
import statistics
import zipfile
from urllib.parse import urlparse

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

BUCKET = "scalable-gdelt-raw-1"
THEME_COL, LOC_COL, URL_COL = 8, 10, 4
QUAKE_WORDS = ("EARTHQUAKE", "AFTERSHOCK", "TREMOR", "TEMBLOR", "RICHTER")
EVENT_ORIGINS = {"E1": "2024-04-02T23:58:12", "E6": "2025-01-20T16:17:00", "E8": "2025-12-27T15:05:00"}
LOC_TYPE_NAME = {"1": "country", "2": "US state", "3": "US city", "4": "world city", "5": "world state"}


def list_gcs():
    from google.cloud import storage
    bucket = storage.Client().bucket(BUCKET)
    blobs = [b for b in bucket.list_blobs(prefix="raw/gkg/") if b.name.endswith(".zip")]
    blobs.sort(key=lambda b: b.name)
    return [(b.name.rsplit("/", 1)[1].split(".")[0], b) for b in blobs]


def list_local(d):
    names = sorted(n for n in os.listdir(d) if n.endswith(".zip"))
    return [(n.split(".")[0], os.path.join(d, n)) for n in names]


def open_text(item, source):
    raw = item.download_as_bytes() if source == "gcs" else open(item, "rb").read()
    z = zipfile.ZipFile(io.BytesIO(raw))
    return z.read(z.namelist()[0]).decode("utf-8", "replace"), len(raw)


def is_quake(theme_cell):
    return any(w in tok.split(",")[0] for tok in theme_cell.split(";") for w in QUAKE_WORDS)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", choices=["gcs", "local"], default="gcs")
    ap.add_argument("--dir", default="data/gkg_zip")
    ap.add_argument("--every", type=int, default=4, help="read every Nth file")
    ap.add_argument("--exclude-events", action="store_true", default=True)
    a = ap.parse_args()

    items = list_gcs() if a.source == "gcs" else list_local(a.dir)
    print(f"{len(items)} files found")

    # coverage per day (uses all files, no download)
    per_day = collections.Counter(s[:8] for s, _ in items)

    sample = [it for i, it in enumerate(items) if i % a.every == 0]
    print(f"reading {len(sample)} files (every {a.every}th)")

    rows_per_file, files_csv = [], []
    totals = collections.Counter()
    loc_all, loc_quake = collections.Counter(), collections.Counter()
    themes, domains = collections.Counter(), collections.Counter()
    by_hour = collections.defaultdict(list)
    seen_urls, dup_urls = set(), 0

    for k, (stamp, item) in enumerate(sample, 1):
        text, zbytes = open_text(item, a.source)
        n = nt = nl = nq = nqtw = 0
        for line in text.splitlines():
            r = line.split("\t")
            if len(r) <= LOC_COL:
                totals["malformed_rows"] += 1
                continue
            n += 1
            th, lo, url = r[THEME_COL], r[LOC_COL], r[URL_COL]
            if not th:
                nt += 1
            if not lo:
                nl += 1
            if url in seen_urls:
                dup_urls += 1
            else:
                seen_urls.add(url)
            domains[urlparse(url).netloc.lower().removeprefix("www.")] += 1
            for tok in th.split(";")[:30]:
                if tok:
                    themes[tok.split(",")[0]] += 1
            q = bool(th) and is_quake(th)
            tw = False
            for loc in lo.split(";"):
                p = loc.split("#")
                if len(p) > 2 and p[0]:
                    loc_all[p[0]] += 1
                    if q:
                        loc_quake[p[0]] += 1
                    if p[2] == "TW":
                        tw = True
            nq += q
            nqtw += q and tw
        hour = int(stamp[8:10])
        by_hour[hour].append(n)
        rows_per_file.append((stamp, n))
        files_csv.append([stamp, n, nt, nl, nq, nqtw, round(zbytes / 1e6, 2)])
        totals.update({"rows": n, "no_themes": nt, "no_locations": nl, "quake": nq, "quake_tw": nqtw})
        if k % 50 == 0:
            print(f"  ...{k}/{len(sample)}")

    with open("eda_files.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["stamp", "rows", "no_themes", "no_locations", "quake_rows", "quake_tw", "zip_mb"])
        w.writerows(files_csv)

    counts = [n for _, n in rows_per_file]
    med = statistics.median(counts)
    low = [(s, n) for s, n in rows_per_file if n < 0.5 * med]
    high = [(s, n) for s, n in rows_per_file if n > 2 * med]
    T = totals["rows"]
    lines = [
        f"files in store: {len(items)} over {len(per_day)} days; sampled: {len(sample)}",
        f"articles (rows) in sample: {T:,}; rows per file: median {med:,.0f}, min {min(counts):,}, max {max(counts):,}",
        f"malformed rows (<{LOC_COL + 1} columns): {totals['malformed_rows']:,}",
        f"missing themes: {totals['no_themes'] / T:.1%}; missing locations: {totals['no_locations'] / T:.1%}",
        f"duplicate URLs across sampled files: {dup_urls:,} ({dup_urls / T:.1%})",
        f"quake-themed articles: {totals['quake']:,} ({totals['quake'] / T:.2%}); of these Taiwan-located: {totals['quake_tw']:,}",
        f"outlier files (< half the median): {len(low)}; (> 2x median): {len(high)}",
        "files with < half the median rows (possible partial publishes): " + ", ".join(f"{s}:{n}" for s, n in low[:10]),
        "top 10 themes: " + ", ".join(f"{t}={c:,}" for t, c in themes.most_common(10)),
        "top 10 source domains: " + ", ".join(f"{d}={c:,}" for d, c in domains.most_common(10)),
        "location types (all articles): " + ", ".join(f"{LOC_TYPE_NAME.get(t, t)}={c:,}" for t, c in loc_all.most_common()),
        "location types (quake articles): " + ", ".join(f"{LOC_TYPE_NAME.get(t, t)}={c:,}" for t, c in loc_quake.most_common()),
        "days with < 96 files: " + ", ".join(f"{d}:{c}" for d, c in sorted(per_day.items()) if c < 96),
    ]
    open("eda_summary.txt", "w").write("\n".join(lines) + "\n")
    print("\n".join(lines))

    # Figure 1: coverage
    days = sorted(per_day)
    plt.figure(figsize=(9, 3.5))
    plt.bar(range(len(days)), [per_day[d] for d in days], color="#4C78A8")
    plt.axhline(96, color="grey", ls="--", lw=1)
    plt.xticks(range(len(days)), [d[4:] for d in days], rotation=90, fontsize=7)
    plt.ylabel("files collected"); plt.title("GKG files per day (96 expected)")
    plt.tight_layout(); plt.savefig("eda_coverage.png", dpi=150); plt.close()

    # Figure 2: rows by hour
    hrs = sorted(by_hour)
    plt.figure(figsize=(9, 3.5))
    plt.boxplot([by_hour[h] for h in hrs], showfliers=True)
    plt.xticks(range(1, len(hrs) + 1), [str(h) for h in hrs])
    plt.xlabel("hour of day (UTC)"); plt.ylabel("articles per file")
    plt.title("Articles per 15-minute file by hour (sample)")
    plt.tight_layout(); plt.savefig("eda_rows_hour.png", dpi=150); plt.close()

    # Figure 3: location types
    plt.figure(figsize=(7, 3.5))
    types = sorted(LOC_TYPE_NAME)
    ta, tq = sum(loc_all.values()) or 1, sum(loc_quake.values()) or 1
    x = range(len(types))
    plt.bar([i - 0.2 for i in x], [loc_all[t] / ta for t in types], 0.4, label="all articles")
    plt.bar([i + 0.2 for i in x], [loc_quake[t] / tq for t in types], 0.4, label="quake articles")
    plt.xticks(list(x), [LOC_TYPE_NAME[t] for t in types]); plt.ylabel("share of location mentions")
    plt.legend(); plt.title("Location types"); plt.tight_layout()
    plt.savefig("eda_loctypes.png", dpi=150); plt.close()

    # Figure 4: event curves
    have = [e for e in EVENT_ORIGINS if os.path.exists(f"event_curve_{e}.csv")]
    if have:
        plt.figure(figsize=(8, 3.8))
        for e in have:
            o = dt.datetime.fromisoformat(EVENT_ORIGINS[e])
            xs, ys = [], []
            for r in csv.DictReader(open(f"event_curve_{e}.csv")):
                t = dt.datetime.strptime(r["timestamp_utc"], "%Y%m%d%H%M%S")
                xs.append((t - o).total_seconds() / 60)
                ys.append(int(r["quake_tw"]))
            plt.plot(xs, ys, marker="o", ms=3, label=e)
        plt.axvline(0, color="grey", ls="--", lw=1)
        plt.xlim(-60, 240); plt.xlabel("minutes after USGS origin time")
        plt.ylabel("Taiwan quake articles per file"); plt.legend()
        plt.title("GDELT reaction to three Taiwan earthquakes")
        plt.tight_layout(); plt.savefig("eda_events.png", dpi=150); plt.close()
    print("\nwrote eda_summary.txt, eda_files.csv, eda_*.png")


if __name__ == "__main__":
    main()
