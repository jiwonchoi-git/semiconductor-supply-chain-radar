"""Read-only status service for the dashboard (runs locally or on Cloud Run).

  GET /            the dashboard page (static/index.html)
  GET /api/status  JSON for the Live tab: collection (GCS), detection (MongoDB gdelt_signal),
                   alerts (MongoDB usgs_events + live_alerts)
  GET /healthz     liveness check

No write endpoints. Answers are cached for CACHE_SECONDS so page refreshes cannot hammer the
database. Needs MONGODB_URI (use a read-only Atlas user). GCS access uses the runtime
service account (Cloud Run) or `gcloud auth application-default login` (local).
FAKE_DATA=1 serves synthetic data for layout tests.
"""
import datetime as dt
import os
import threading
import time

from flask import Flask, jsonify, send_from_directory

app = Flask(__name__, static_folder="static", static_url_path="/static")
BUCKET = os.environ.get("BUCKET", "scalable-gdelt-raw-1")
CACHE_SECONDS = int(os.environ.get("CACHE_SECONDS", "30"))
FAKE = os.environ.get("FAKE_DATA") == "1"
RANK = {"HIGH": 3, "LOW": 2, "NONE": 1}

_cache = {"t": 0.0, "v": None}
_lock = threading.Lock()
_db = None
_bucket = None


def utcnow():
    return dt.datetime.now(dt.timezone.utc)


def db():
    global _db
    if _db is None:
        from pymongo import MongoClient
        _db = MongoClient(os.environ["MONGODB_URI"], serverSelectionTimeoutMS=8000)["radar"]
    return _db


def bucket():
    global _bucket
    if _bucket is None:
        from google.cloud import storage
        _bucket = storage.Client().bucket(BUCKET)
    return _bucket


def section(fn):
    try:
        return fn()
    except Exception as e:  # one broken source must not blank the whole page
        return {"error": f"{type(e).__name__}: {str(e)[:160]}"}


def ingestion():
    now = utcnow()
    per_day, latest = {}, ""
    for i in range(7):
        day = (now - dt.timedelta(days=i)).strftime("%Y%m%d")
        names = [b.name for b in bucket().list_blobs(prefix=f"raw/gkg/{day}", fields="items(name),nextPageToken")]
        per_day[day] = len(names)
        if names:
            latest = max(latest, max(n.rsplit("/", 1)[-1][:14] for n in names))
    lag = None
    if latest:
        t = dt.datetime.strptime(latest, "%Y%m%d%H%M%S").replace(tzinfo=dt.timezone.utc)
        lag = round((now - t).total_seconds() / 60.0, 1)
    return {"latest_file": latest or None, "lag_min": lag, "per_day": per_day}


def detection():
    rows = list(db()["gdelt_signal"].find({}, {"_id": 0}).sort("ts_str", -1).limit(96))
    rows.reverse()
    thr = rows[-1].get("threshold", 5) if rows else 5
    return {"threshold": thr, "series": [
        {"ts_str": r["ts_str"], "rows": r.get("rows"), "quake_tw": r.get("quake_tw", 0), "alert": bool(r.get("alert"))}
        for r in rows]}


def usgs():
    events = list(db()["usgs_events"].find({}, {"_id": 0}).sort("origin_utc", -1).limit(12))
    ids = [e["event_id"] for e in events]
    by_event = {}
    for a in db()["live_alerts"].find({"event_id": {"$in": ids}}, {"_id": 0}):
        by_event.setdefault(a["event_id"], []).append(a)
    out = []
    for e in events:
        cl = sorted(by_event.get(e["event_id"], []), key=lambda a: a["dist_km"])
        top = max((c["tier"] for c in cl), key=lambda t: RANK[t], default="NONE")
        out.append({"event_id": e["event_id"], "mag": e["mag"], "place": e.get("place"), "lat": e["lat"],
                    "lon": e["lon"], "origin_utc": e["origin_utc"], "live": e.get("live", False),
                    "publication_delay_min": e.get("publication_delay_min"), "top": top,
                    "clusters": [{"name": c["cluster"].replace("_", " "), "tier": c["tier"],
                                  "dist_km": c["dist_km"]} for c in cl]})
    return {"events": out}


def fake():
    now = utcnow()
    stamp = (now - dt.timedelta(minutes=9)).strftime("%Y%m%d%H%M00")
    series = []
    t0 = now - dt.timedelta(hours=8)
    for i in range(30):
        t = t0 + dt.timedelta(minutes=15 * i)
        n = 0 if i < 12 else [13, 32, 26, 41, 39, 45, 52, 66, 59, 58, 49, 90, 64, 66, 70, 66, 77, 71][min(i - 12, 17)]
        series.append({"ts_str": t.strftime("%Y%m%d%H%M00"), "rows": 1800, "quake_tw": n, "alert": n >= 5})
    return {
        "ingestion": {"latest_file": stamp, "lag_min": 9.0,
                      "per_day": {(now - dt.timedelta(days=i)).strftime("%Y%m%d"): c
                                  for i, c in enumerate([61, 95, 88, 70, 93, 52, 80])}},
        "detection": {"threshold": 5, "series": series},
        "usgs": {"events": [
            {"event_id": "demo1", "mag": 6.0, "place": "Tainan, Taiwan (synthetic)", "lat": 23.18, "lon": 120.54,
             "origin_utc": "2026-12-11T08:12:00+00:00", "live": True, "publication_delay_min": 6.5, "top": "HIGH",
             "clusters": [{"name": "tainan stsp", "tier": "HIGH", "dist_km": 28},
                          {"name": "kaohsiung nanzi", "tier": "HIGH", "dist_km": 58},
                          {"name": "taichung ctsp", "tier": "LOW", "dist_km": 115}]},
            {"event_id": "us6000udef", "mag": 5.3, "place": "83 km ESE of Hengchun, Taiwan", "lat": 21.8,
             "lon": 121.3, "origin_utc": "2026-11-25T08:47:16+00:00", "live": False,
             "publication_delay_min": None, "top": "NONE", "clusters": []}]},
    }


def build_status():
    if FAKE:
        body = fake()
    else:
        body = {"ingestion": section(ingestion), "detection": section(detection), "usgs": section(usgs)}
    body["generated_utc"] = utcnow().strftime("%Y-%m-%dT%H:%M:%S")
    return body


@app.route("/api/status")
def status():
    with _lock:
        if _cache["v"] is None or time.time() - _cache["t"] > CACHE_SECONDS:
            _cache["v"], _cache["t"] = build_status(), time.time()
        resp = jsonify(_cache["v"])
    resp.headers["Cache-Control"] = "no-store"
    return resp


@app.route("/healthz")
def healthz():
    return "ok"


@app.route("/")
def index():
    return send_from_directory(app.static_folder, "index.html")


if __name__ == "__main__":
    app.run(host="127.0.0.1", port=int(os.environ.get("PORT", "8080")))
