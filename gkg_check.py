"""Inspect GKG files already stored in GCS: which columns exist, and do disaster themes appear?

Usage:
  python3 gkg_check.py 20240403            # all gkg files whose name starts with this prefix
  python3 gkg_check.py 20240402 20240403   # several prefixes
Optional: --max 40  (max number of files to read, default 40)
"""
import argparse
import collections
import io
import re
import zipfile

from google.cloud import storage

BUCKET = "scalable-gdelt-raw-1"
THEME_TOKEN = re.compile(r"^[A-Z][A-Z0-9_]+,\d+$")
KEYWORDS = ("EARTHQUAKE", "DISASTER", "TYPHOON", "HURRICANE", "FLOOD", "TSUNAMI",
            "VOLCAN", "STRIKE", "SEMICONDUCTOR", "SUPPLY")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("prefixes", nargs="+")
    ap.add_argument("--max", type=int, default=40)
    args = ap.parse_args()

    bucket = storage.Client().bucket(BUCKET)
    blobs = []
    for p in args.prefixes:
        blobs += list(bucket.list_blobs(prefix=f"raw/gkg/{p}"))
    blobs = blobs[: args.max]
    print(f"files read: {len(blobs)}")

    rows = []
    for b in blobs:
        z = zipfile.ZipFile(io.BytesIO(b.download_as_bytes()))
        text = z.read(z.namelist()[0]).decode("utf-8", "replace")
        rows += [r.split("\t") for r in text.splitlines() if r]
    if not rows:
        print("no rows found; check the prefix")
        return
    ncols = collections.Counter(len(r) for r in rows).most_common(1)[0][0]
    print(f"rows: {len(rows)}   most common column count: {ncols}")

    # per-column fill rate and a short example
    print("\ncolumn: non-empty %, example (cut to 50 chars)")
    first = rows[0]
    for i in range(ncols):
        filled = sum(1 for r in rows if len(r) > i and r[i])
        ex = next((r[i] for r in rows if len(r) > i and r[i]), "")
        print(f"  {i:2d}: {filled / len(rows):4.0%}  {ex[:50]}")

    # find the theme column: most cells whose first token looks like THEME,offset
    best, best_frac = None, 0.0
    for i in range(ncols):
        hit = 0
        for r in rows:
            if len(r) > i and r[i]:
                if THEME_TOKEN.match(r[i].split(";")[0]):
                    hit += 1
        if hit / len(rows) > best_frac:
            best, best_frac = i, hit / len(rows)
    print(f"\ntheme column guess: {best} ({best_frac:.0%} of rows)")
    if best is None:
        return

    counts = collections.Counter()
    docs = collections.defaultdict(list)
    for r in rows:
        if len(r) <= best or not r[best]:
            continue
        names = {t.split(",")[0] for t in r[best].split(";") if t}
        for n in names:
            if any(k in n for k in KEYWORDS):
                counts[n] += 1
                if len(docs[n]) < 2:
                    docs[n].append(r[4] if len(r) > 4 else "")
    print("\ntheme names containing disaster/supply keywords (rows containing it):")
    for n, c in counts.most_common(30):
        print(f"  {c:6d}  {n}   e.g. {docs[n][0][:80]}")
    if not counts:
        print("  none found in this sample")


if __name__ == "__main__":
    main()
