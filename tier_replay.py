"""Replay the tier rule on every labeled event: which fab cluster gets HIGH / LOW / NONE.

Reads event_labels_draft.csv and fab_sites_v2.csv (Taiwan clusters, one row each).
Writes tier_replay.csv and prints a table plus a label-vs-alert summary.

Tier rule (same table as quake_tiers.py): (min magnitude, HIGH km, LOW km)
  7.0: 150/300, 6.0: 75/150, 5.0: 30/75; below M5 -> NONE.
Event magnitude = USGS magnitude (not news).

Usage: python3 tier_replay.py [--sites fab_sites_v2.csv] [--labels event_labels_draft.csv]
"""
import argparse
import csv
import math

THRESHOLDS = [(7.0, 150.0, 300.0), (6.0, 75.0, 150.0), (5.0, 30.0, 75.0)]


def tier(mag, d):
    for m, hi, lo in THRESHOLDS:
        if mag >= m:
            return "HIGH" if d <= hi else "LOW" if d <= lo else "NONE"
    return "NONE"


def hav(lat1, lon1, lat2, lon2):
    p1, p2 = math.radians(lat1), math.radians(lat2)
    a = (math.sin((p2 - p1) / 2) ** 2
         + math.cos(p1) * math.cos(p2) * math.sin(math.radians(lon2 - lon1) / 2) ** 2)
    return 2 * 6371.0 * math.asin(math.sqrt(a))


def load_clusters(path, country="TW"):
    out = {}
    with open(path, newline="") as f:
        for r in csv.DictReader(f):
            if r["country"] != country:
                continue
            lat = r.get("lat") or r.get("lat_approx")
            lon = r.get("lon") or r.get("lon_approx")
            out.setdefault(r["cluster"], (float(lat), float(lon)))
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sites", default="fab_sites_v2.csv")
    ap.add_argument("--labels", default="event_labels_draft.csv")
    a = ap.parse_args()
    clusters = load_clusters(a.sites)
    names = sorted(clusters)
    events = list(csv.DictReader(open(a.labels, newline="")))

    rows = []
    print(f"{'event':5} {'M':>4} {'label':22} " + " ".join(f"{n[:12]:>12}" for n in names))
    for e in events:
        mag, lat, lon = float(e["usgs_mag"]), float(e["lat"]), float(e["lon"])
        cells = []
        for n in names:
            d = hav(lat, lon, *clusters[n])
            t = tier(mag, d)
            cells.append(f"{t}({d:.0f})")
            rows.append([e["event_id"], mag, e["label"], n, round(d, 1), t])
        print(f"{e['event_id']:5} {mag:4.1f} {e['label']:22} " + " ".join(f"{c:>12}" for c in cells))

    with open("tier_replay.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["event_id", "usgs_mag", "label", "cluster", "dist_km", "tier"])
        w.writerows(rows)

    print("\n== label vs alert (any cluster HIGH / any LOW / none) ==")
    for e in events:
        ts = [r[5] for r in rows if r[0] == e["event_id"]]
        top = "HIGH" if "HIGH" in ts else "LOW" if "LOW" in ts else "NONE"
        print(f"  {e['event_id']:4} M{e['usgs_mag']:>4}  label={e['label']:22} highest alert={top}")


if __name__ == "__main__":
    main()
