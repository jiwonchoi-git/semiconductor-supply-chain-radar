"""Load the fab site table into MongoDB (collection radar.sites) and query by distance.

Needs: pip install pymongo ; export MONGODB_URI='mongodb+srv://USER:PASS@radar.xxxx.mongodb.net/'

Load (idempotent: re-running updates the same documents):
  python3 load_sites.py fab_sites_v2.csv

Distance query from an epicenter (uses MongoDB $geoNear, meters -> km):
  python3 load_sites.py --near 24.1021 121.6812 --radius-km 300
"""
import argparse
import csv
import os

DB = "radar"
COLL = "sites"

VALIDATOR = {
    "$jsonSchema": {
        "bsonType": "object",
        "required": ["site_id", "company", "site", "country", "cluster", "location"],
        "properties": {
            "site_id": {"bsonType": "int"},
            "company": {"bsonType": "string"},
            "site": {"bsonType": "string"},
            "country": {"enum": ["TW", "KR", "JP", "US", "OTHER"]},
            "cluster": {"bsonType": "string"},
            "coord_verified": {"bsonType": "bool"},
            "location": {
                "bsonType": "object",
                "required": ["type", "coordinates"],
                "properties": {
                    "type": {"enum": ["Point"]},
                    "coordinates": {
                        "bsonType": "array",
                        "minItems": 2,
                        "maxItems": 2,
                        "items": {"bsonType": "double"},
                    },
                },
            },
        },
    }
}


def read_docs(path):
    docs = []
    with open(path, newline="", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            lat, lon = float(r["lat"]), float(r["lon"])
            assert -90 <= lat <= 90 and -180 <= lon <= 180, f"bad coordinates in row {r['site_id']}"
            docs.append({
                "site_id": int(r["site_id"]),
                "company": r["company"],
                "site": r["site"],
                "area": r["area"],
                "country": r["country"],
                "cluster": r["cluster"],
                # GeoJSON order is [longitude, latitude]
                "location": {"type": "Point", "coordinates": [lon, lat]},
                "coord_verified": r["coord_verified"].strip().lower() == "true",
                "source_url": r["source_url"],
                "note": r["note"],
            })
    return docs


def get_collection():
    from pymongo import MongoClient
    db = MongoClient(os.environ["MONGODB_URI"])[DB]
    if COLL not in db.list_collection_names():
        db.create_collection(COLL, validator=VALIDATOR)
    else:
        db.command("collMod", COLL, validator=VALIDATOR)
    return db[COLL]


def load(path):
    from pymongo import ASCENDING, GEOSPHERE
    docs = read_docs(path)
    coll = get_collection()
    for d in docs:
        # the CSV is the source of truth (including coord_verified)
        coll.update_one({"site_id": d["site_id"]}, {"$set": d}, upsert=True)
    coll.create_index([("location", GEOSPHERE)])
    coll.create_index([("cluster", ASCENDING)])
    print(f"loaded {len(docs)} sites; total in collection: {coll.count_documents({})}")


def near(lat, lon, radius_km):
    coll = get_collection()
    pipeline = [{
        "$geoNear": {
            "near": {"type": "Point", "coordinates": [lon, lat]},
            "distanceField": "dist_m",
            "maxDistance": radius_km * 1000,
            "spherical": True,
        }
    }, {"$project": {"_id": 0, "site_id": 1, "company": 1, "site": 1, "cluster": 1, "dist_m": 1}}]
    rows = list(coll.aggregate(pipeline))
    print(f"{len(rows)} sites within {radius_km} km of ({lat}, {lon})")
    for r in rows:
        print(f"  {r['dist_m'] / 1000:7.1f} km  {r['cluster']:16s} {r['company']} - {r['site']}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("csv", nargs="?")
    ap.add_argument("--near", nargs=2, type=float, metavar=("LAT", "LON"))
    ap.add_argument("--radius-km", type=float, default=300)
    a = ap.parse_args()
    if a.near:
        near(a.near[0], a.near[1], a.radius_km)
    elif a.csv:
        load(a.csv)
    else:
        ap.error("give a CSV path to load, or --near LAT LON")


if __name__ == "__main__":
    main()
