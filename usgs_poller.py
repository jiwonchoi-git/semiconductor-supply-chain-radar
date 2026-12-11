"""USGS live poller: new or revised Taiwan-area earthquakes -> Pub/Sub topic (+ raw JSON in GCS).

Every --interval seconds it asks the USGS FDSN event service for events within --radius-km of
Taiwan that were updated after the last poll. An event is published once per revision: the
state file remembers {event_id: updated_ms}, so polling twice returns nothing new (idempotent).
Each message carries first_seen_utc so the consumer can measure real USGS publication delay.

Usage:
  python3 usgs_poller.py --dry-run --once --lookback-hours 168     # print what would be published
  python3 usgs_poller.py --once --lookback-hours 168               # publish backlog once
  python3 usgs_poller.py                                           # live loop, every 60 s

Needs for publishing: pip install google-cloud-pubsub, ADC login, topic from setup commands.
"""
import argparse
import datetime as dt
import json
import os
import time
import urllib.parse
import urllib.request

PROJECT = os.environ.get("GOOGLE_CLOUD_PROJECT", "supply-chain-radar-514505")
BUCKET = "scalable-gdelt-raw-1"
FDSN = "https://earthquake.usgs.gov/fdsnws/event/1/query"
CENTER = (23.7, 121.0)  # Taiwan


def utc_now():
    return dt.datetime.now(dt.timezone.utc)


def iso(t):
    return t.strftime("%Y-%m-%dT%H:%M:%S")


def ms_to_dt(ms):
    return dt.datetime.fromtimestamp(ms / 1000.0, dt.timezone.utc)


def build_url(updated_after, minmag, radius_km):
    q = {"format": "geojson", "orderby": "time", "limit": 200,
         "minmagnitude": minmag, "latitude": CENTER[0], "longitude": CENTER[1],
         "maxradiuskm": radius_km, "updatedafter": updated_after}
    return FDSN + "?" + urllib.parse.urlencode(q)


def fetch(url):
    req = urllib.request.Request(url, headers={"User-Agent": "radar-poller/1.0 (course project)"})
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.load(r).get("features", [])


def to_message(feature, first_seen, revision, interval):
    p, (lon, lat, depth) = feature["properties"], feature["geometry"]["coordinates"]
    updated = ms_to_dt(p["updated"])
    return {
        "event_id": feature["id"],
        "mag": p.get("mag"),
        "place": p.get("place"),
        "lat": lat, "lon": lon, "depth_km": depth,
        "status": p.get("status"),
        "origin_utc": ms_to_dt(p["time"]).isoformat(),
        "updated_utc": updated.isoformat(),
        "updated_ms": p["updated"],
        "first_seen_utc": first_seen.isoformat(),
        "revision": revision,
        # seen within a few poll intervals of its update: a live observation, not backlog
        "live": (first_seen - updated).total_seconds() <= 3 * interval,
    }


def process_features(features, seen, first_seen, interval):
    """Return (messages, new_seen). Skips events whose (id, updated) was already published."""
    msgs, new_seen = [], dict(seen)
    for f in features:
        eid, upd = f["id"], f["properties"]["updated"]
        if new_seen.get(eid) == upd:
            continue
        msgs.append((f, to_message(f, first_seen, eid in new_seen, interval)))
        new_seen[eid] = upd
    return msgs, new_seen


def load_state(path):
    if os.path.exists(path):
        return json.load(open(path))
    return {"updated_after": None, "seen": {}}


def save_state(path, state):
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    tmp = path + ".tmp"
    json.dump(state, open(tmp, "w"))
    os.replace(tmp, path)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--interval", type=int, default=60)
    ap.add_argument("--minmag", type=float, default=4.5)
    ap.add_argument("--radius-km", type=float, default=500.0)
    ap.add_argument("--lookback-hours", type=float, default=24.0, help="only on first run")
    ap.add_argument("--topic", default="quake-events")
    ap.add_argument("--state", default="out/usgs_state.json")
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--dry-run", action="store_true", help="print, do not publish or write GCS")
    ap.add_argument("--no-gcs", action="store_true")
    a = ap.parse_args()

    publisher = bucket = topic_path = None
    if not a.dry_run:
        from google.cloud import pubsub_v1
        publisher = pubsub_v1.PublisherClient()
        topic_path = publisher.topic_path(PROJECT, a.topic)
        if not a.no_gcs:
            from google.cloud import storage
            bucket = storage.Client().bucket(BUCKET)

    state = load_state(a.state)
    while True:
        now = utc_now()
        after = state["updated_after"] or iso(now - dt.timedelta(hours=a.lookback_hours))
        try:
            feats = fetch(build_url(after, a.minmag, a.radius_km))
        except Exception as e:  # network blip: try again next round
            print(f"[usgs] fetch failed: {e}", flush=True)
            feats = []
        msgs, state["seen"] = process_features(feats, state["seen"], now, a.interval)
        for f, m in msgs:
            tag = "REVISION" if m["revision"] else "NEW"
            print(f"[usgs] {tag} {m['event_id']} M{m['mag']} {m['place']} origin {m['origin_utc']} "
                  f"live={m['live']}", flush=True)
            if a.dry_run:
                continue
            if bucket is not None:
                blob = bucket.blob(f"raw/usgs/{m['event_id']}_{m['updated_ms']}.json")
                if not blob.exists():
                    blob.upload_from_string(json.dumps(f), content_type="application/json")
            publisher.publish(topic_path, json.dumps(m).encode(), event_id=m["event_id"],
                              updated_ms=str(m["updated_ms"])).result(timeout=30)
        if feats:
            newest = max(f["properties"]["updated"] for f in feats)
            state["updated_after"] = iso(ms_to_dt(newest))
        elif state["updated_after"] is None:
            state["updated_after"] = after
        if not a.dry_run:
            save_state(a.state, state)
        print(f"[usgs] poll done: {len(feats)} returned, {len(msgs)} published", flush=True)
        if a.once:
            break
        time.sleep(a.interval)


if __name__ == "__main__":
    main()
