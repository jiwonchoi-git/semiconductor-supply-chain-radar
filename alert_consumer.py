"""Pub/Sub consumer: USGS earthquake message -> tier per fab cluster -> MongoDB.

For each message it applies the same tier rule as tier_replay.py to every Taiwan fab cluster,
upserts one doc per (event_id, cluster) into radar.live_alerts, and records the event in
radar.usgs_events with the measured publication delay (first_seen - origin) for live events.
Writes are idempotent: Pub/Sub delivers at least once, so a repeat or an older revision is skipped.

Usage:
  python3 alert_consumer.py --from-file msg.json --no-mongo        # test logic without Pub/Sub
  python3 alert_consumer.py --timeout 120                          # pull for 2 minutes
  python3 alert_consumer.py                                        # run until Ctrl-C

Needs MONGODB_URI (unless --no-mongo) and fab_sites_v2.csv in the working folder.
"""
import argparse
import datetime as dt
import json
import os

from tier_replay import hav, load_clusters, tier

PROJECT = os.environ.get("GOOGLE_CLOUD_PROJECT", "supply-chain-radar-514505")


def build_docs(msg, clusters):
    mag = float(msg["mag"] or 0.0)
    origin = dt.datetime.fromisoformat(msg["origin_utc"])
    seen = dt.datetime.fromisoformat(msg["first_seen_utc"])
    docs = []
    for name, (lat, lon) in sorted(clusters.items()):
        d = hav(msg["lat"], msg["lon"], lat, lon)
        docs.append({"event_id": msg["event_id"], "usgs_mag": mag, "cluster": name,
                     "dist_km": round(d, 1), "tier": tier(mag, d),
                     "origin_utc": msg["origin_utc"], "updated_ms": int(msg["updated_ms"]),
                     "first_seen_utc": msg["first_seen_utc"]})
    latency = None
    if msg.get("live") and not msg.get("revision"):
        latency = round((seen - origin).total_seconds() / 60.0, 1)
    event = {"event_id": msg["event_id"], "mag": mag, "place": msg.get("place"),
             "lat": msg["lat"], "lon": msg["lon"], "origin_utc": msg["origin_utc"],
             "updated_ms": int(msg["updated_ms"]), "first_seen_utc": msg["first_seen_utc"],
             "live": bool(msg.get("live")), "publication_delay_min": latency}
    return docs, event


def store(db, docs, event):
    """Idempotent upsert; ignore a message older than what is stored. Returns True if written."""
    cur = db["usgs_events"].find_one({"event_id": event["event_id"]}, {"updated_ms": 1})
    if cur and cur["updated_ms"] >= event["updated_ms"]:
        return False
    keep = db["usgs_events"].find_one({"event_id": event["event_id"], "publication_delay_min": {"$ne": None}},
                                      {"publication_delay_min": 1, "first_seen_utc": 1})
    if keep and event["publication_delay_min"] is None:  # a revision must not erase the first measurement
        event["publication_delay_min"] = keep["publication_delay_min"]
        event["first_seen_utc"] = keep["first_seen_utc"]
    db["usgs_events"].update_one({"event_id": event["event_id"]}, {"$set": event}, upsert=True)
    for d in docs:
        db["live_alerts"].update_one({"event_id": d["event_id"], "cluster": d["cluster"]},
                                     {"$set": d}, upsert=True)
    return True


def handle(msg, clusters, db):
    docs, event = build_docs(msg, clusters)
    written = True if db is None else store(db, docs, event)
    top = "HIGH" if any(d["tier"] == "HIGH" for d in docs) else \
          "LOW" if any(d["tier"] == "LOW" for d in docs) else "NONE"
    detail = ", ".join(f"{d['cluster']}={d['tier']}({d['dist_km']:.0f})" for d in docs if d["tier"] != "NONE")
    print(f"[alert] {msg['event_id']} M{event['mag']} {msg.get('place')}: top={top} "
          f"{detail or 'no cluster in range'} | delay={event['publication_delay_min']} min "
          f"| {'stored' if written else 'skipped (older or duplicate)'}", flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sites", default="fab_sites_v2.csv")
    ap.add_argument("--subscription", default="quake-events-sub")
    ap.add_argument("--timeout", type=float, default=None)
    ap.add_argument("--from-file", help="JSON file with one message or a list (no Pub/Sub)")
    ap.add_argument("--no-mongo", action="store_true")
    a = ap.parse_args()

    clusters = load_clusters(a.sites)
    db = None
    if not a.no_mongo:
        from pymongo import MongoClient
        db = MongoClient(os.environ["MONGODB_URI"], serverSelectionTimeoutMS=15000)["radar"]

    if a.from_file:
        data = json.load(open(a.from_file))
        for m in (data if isinstance(data, list) else [data]):
            handle(m, clusters, db)
        return

    from google.cloud import pubsub_v1
    sub = pubsub_v1.SubscriberClient()
    path = sub.subscription_path(PROJECT, a.subscription)

    def callback(message):
        try:
            handle(json.loads(message.data.decode()), clusters, db)
            message.ack()
        except Exception as e:
            print(f"[alert] failed, will be redelivered: {e}", flush=True)
            message.nack()

    future = sub.subscribe(path, callback=callback)
    print(f"listening on {path} (timeout={a.timeout})", flush=True)
    try:
        future.result(timeout=a.timeout)
    except Exception:
        future.cancel()


if __name__ == "__main__":
    main()
