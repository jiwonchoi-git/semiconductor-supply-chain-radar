"""Tier each fab cluster for one earthquake: HIGH / LOW / NONE.

Rule (placeholder thresholds, to be calibrated against reported impacts):
  magnitude >= 7.0 : HIGH <= 150 km, LOW <= 300 km
  magnitude >= 6.0 : HIGH <=  75 km, LOW <= 150 km
  magnitude >= 5.0 : HIGH <=  30 km, LOW <=  75 km
  magnitude <  5.0 : no alert

Usage:
  python3 quake_tiers.py --preset hualien2024_main
  python3 quake_tiers.py --preset hualien2024_aftershock
  python3 quake_tiers.py --mag 6.5 --lat 23.0 --lon 120.5
Reads fab_sites_v2.csv (columns: company, site, country, lat, lon, cluster).
"""
import argparse
import csv
import math

# (min magnitude, HIGH radius km, LOW radius km), checked from the top
THRESHOLDS = [(7.0, 150.0, 300.0), (6.0, 75.0, 150.0), (5.0, 30.0, 75.0)]

# USGS catalog values for 2024-04-02 23:58 UTC (main) and 2024-04-03 00:11 UTC (aftershock)
PRESETS = {
    "hualien2024_main": (7.4, 23.8356, 121.5976),
    "hualien2024_aftershock": (6.4, 24.1021, 121.6812),
}


def haversine_km(lat1, lon1, lat2, lon2):
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lon2 - lon1)
    h = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(h))


def tier(mag, dist_km):
    for min_mag, high, low in THRESHOLDS:
        if mag >= min_mag:
            if dist_km <= high:
                return "HIGH"
            if dist_km <= low:
                return "LOW"
            return "NONE"
    return "NO_ALERT"


def load_clusters(path):
    clusters = {}
    with open(path, newline="", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            c = clusters.setdefault(r["cluster"], {
                "lat": float(r["lat"]), "lon": float(r["lon"]),
                "country": r["country"], "sites": []})
            c["sites"].append(f"{r['company']} {r['site']}")
    return clusters


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sites", default="fab_sites_v2.csv")
    ap.add_argument("--preset", choices=sorted(PRESETS))
    ap.add_argument("--mag", type=float)
    ap.add_argument("--lat", type=float)
    ap.add_argument("--lon", type=float)
    a = ap.parse_args()
    if a.preset:
        mag, lat, lon = PRESETS[a.preset]
    elif None not in (a.mag, a.lat, a.lon):
        mag, lat, lon = a.mag, a.lat, a.lon
    else:
        ap.error("give --preset, or --mag --lat --lon")

    rows = []
    for name, c in load_clusters(a.sites).items():
        d = haversine_km(lat, lon, c["lat"], c["lon"])
        rows.append((d, name, c["country"], tier(mag, d), len(c["sites"])))
    rows.sort()
    print(f"M{mag} at ({lat}, {lon})")
    print(f"{'cluster':18s} {'country':7s} {'dist km':>8s}  {'tier':9s} sites")
    for d, name, country, t, n in rows:
        print(f"{name:18s} {country:7s} {d:8.1f}  {t:9s} {n}")


if __name__ == "__main__":
    main()
