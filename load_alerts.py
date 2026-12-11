"""Store replay alerts in MongoDB, then count them twice (MQL vs Spark SQL) and compare.

Input : tier_replay.csv (from tier_replay.py)
Store : MongoDB radar.alerts, one doc per (event_id, cluster), $jsonSchema-validated, upserted.
Check : the same two summaries computed
          (1) by a MongoDB aggregation on the stored documents, and
          (2) by Spark SQL on the source CSV.
        Exit code 1 and a printed diff if they disagree.

Needs env MONGODB_URI. Usage: python3 load_alerts.py [--csv tier_replay.csv]
"""
import argparse
import csv
import os
import sys

from pymongo import ASCENDING, MongoClient, UpdateOne

RANK = {"NONE": 1, "LOW": 2, "HIGH": 3}
NAME = {v: k for k, v in RANK.items()}

VALIDATOR = {"$jsonSchema": {
    "bsonType": "object",
    "required": ["event_id", "usgs_mag", "label", "cluster", "dist_km", "tier"],
    "properties": {
        "event_id": {"bsonType": "string"},
        "usgs_mag": {"bsonType": "double", "minimum": 0, "maximum": 10},
        "label": {"bsonType": "string"},
        "cluster": {"bsonType": "string"},
        "dist_km": {"bsonType": "double", "minimum": 0},
        "tier": {"enum": ["HIGH", "LOW", "NONE"]},
    }}}


def read_rows(path):
    out = []
    with open(path, newline="") as f:
        for r in csv.DictReader(f):
            out.append({"event_id": r["event_id"], "usgs_mag": float(r["usgs_mag"]),
                        "label": r["label"], "cluster": r["cluster"],
                        "dist_km": float(r["dist_km"]), "tier": r["tier"]})
    return out


def load(coll, rows):
    ops = [UpdateOne({"event_id": d["event_id"], "cluster": d["cluster"]}, {"$set": d}, upsert=True)
           for d in rows]
    res = coll.bulk_write(ops)
    coll.create_index([("event_id", ASCENDING), ("cluster", ASCENDING)], unique=True)
    print(f"[mongo] upserted={res.upserted_count} modified={res.modified_count} total_docs={coll.count_documents({})}")


def summarize_mql(coll):
    out = {}
    for d in coll.aggregate([{"$group": {"_id": "$tier", "n": {"$sum": 1}}}]):
        out[f"cells:{d['_id']}"] = d["n"]
    pipe = [
        {"$addFields": {"rank": {"$switch": {"branches": [
            {"case": {"$eq": ["$tier", "HIGH"]}, "then": 3},
            {"case": {"$eq": ["$tier", "LOW"]}, "then": 2}], "default": 1}}}},
        {"$group": {"_id": "$event_id", "label": {"$first": "$label"}, "top": {"$max": "$rank"}}},
        {"$group": {"_id": {"label": "$label", "top": "$top"}, "n": {"$sum": 1}}},
    ]
    for d in coll.aggregate(pipe):
        out[f"events:{d['_id']['label']}|{NAME[d['_id']['top']]}"] = d["n"]
    return out


def summarize_spark(csv_path):
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.master("local[*]").appName("alerts-check")
             .config("spark.ui.showConsoleProgress", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    spark.read.option("header", True).csv(csv_path).createOrReplaceTempView("alerts")
    out = {}
    for r in spark.sql("SELECT tier, count(*) n FROM alerts GROUP BY tier").collect():
        out[f"cells:{r['tier']}"] = r["n"]
    q = """
      SELECT label, top, count(*) n FROM (
        SELECT event_id, first(label) label,
               max(CASE tier WHEN 'HIGH' THEN 3 WHEN 'LOW' THEN 2 ELSE 1 END) top
        FROM alerts GROUP BY event_id) GROUP BY label, top"""
    for r in spark.sql(q).collect():
        out[f"events:{r['label']}|{NAME[r['top']]}"] = r["n"]
    spark.stop()
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--csv", default="tier_replay.csv")
    ap.add_argument("--no-mongo-load", action="store_true", help="skip the upsert, only compare")
    a = ap.parse_args()

    uri = os.environ.get("MONGODB_URI")
    if not uri:
        sys.exit("MONGODB_URI is not set")
    db = MongoClient(uri, serverSelectionTimeoutMS=15000)["radar"]
    if "alerts" not in db.list_collection_names():
        db.create_collection("alerts", validator=VALIDATOR)
    else:
        db.command("collMod", "alerts", validator=VALIDATOR)
    coll = db["alerts"]

    rows = read_rows(a.csv)
    if not a.no_mongo_load:
        load(coll, rows)

    m = summarize_mql(coll)
    s = summarize_spark(a.csv)
    print("\n== counts (MQL on MongoDB | Spark SQL on CSV) ==")
    keys = sorted(set(m) | set(s))
    bad = 0
    for k in keys:
        flag = "" if m.get(k) == s.get(k) else "   <-- DIFFERS"
        bad += bool(flag)
        print(f"  {k:55} {str(m.get(k)):>4} | {str(s.get(k)):>4}{flag}")
    print(f"\n{len(keys)} counts compared, {bad} differ")
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
