"""Build docs/index.html and service/static/index.html: one self-contained interactive page
(Leaflet inlined, replay data embedded from the project CSV files).

Usage (from the project folder):
  mkdir -p /tmp/lf && (cd /tmp/lf && npm install leaflet@1.9.4)
  python3 dashboard/build_dashboard.py . /tmp/lf/node_modules/leaflet/dist

Reads event_labels_draft.csv, fab_sites_v2.csv, event_curve_E*.csv; template is dashboard/template.html.
"""
import csv
import datetime as dt
import json
import os
import sys

FINAL = sys.argv[1]
HERE = os.path.dirname(os.path.abspath(__file__))
LEAFLET = sys.argv[2]

NAMES = {"hsinchu_sp": "Hsinchu Science Park", "taichung_ctsp": "Taichung (CTSP)",
         "taichung_houli": "Taichung Houli", "taoyuan": "Taoyuan",
         "tainan_stsp": "Tainan (STSP)", "kaohsiung_nanzi": "Kaohsiung (Nanzi)"}


def parse_ts(s):
    s = s.replace("Z", "")
    for f in ("%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M"):
        try:
            return dt.datetime.strptime(s, f)
        except ValueError:
            pass
    raise ValueError(s)


events = []
for r in csv.DictReader(open(os.path.join(FINAL, "event_labels_draft.csv"), newline="")):
    events.append({"id": r["event_id"], "origin": r["origin_utc"], "mag": float(r["usgs_mag"]),
                   "lat": float(r["lat"]), "lon": float(r["lon"]), "label": r["label"],
                   "evidence": r["evidence"],
                   "sources": [u.strip() for u in r["sources"].split("|") if u.strip().startswith("http")]})

clusters = {}
for r in csv.DictReader(open(os.path.join(FINAL, "fab_sites_v2.csv"), newline="")):
    if r["country"] != "TW":
        continue
    c = clusters.setdefault(r["cluster"], {"name": NAMES.get(r["cluster"], r["cluster"]),
                                           "lat": float(r["lat"]), "lon": float(r["lon"]), "sites": []})
    c["sites"].append(f'{r["company"]} {r["site"]}')

curves = {}
for e in events:
    p = os.path.join(FINAL, f"event_curve_{e['id']}.csv")
    if not os.path.exists(p):
        continue
    o = parse_ts(e["origin"])
    pts = []
    for r in csv.DictReader(open(p, newline="")):
        t = dt.datetime.strptime(r["timestamp_utc"], "%Y%m%d%H%M%S")
        pts.append({"t": round((t - o).total_seconds() / 60.0, 2), "n": int(r["quake_tw"]),
                    "ts": r["timestamp_utc"][8:12]})
    curves[e["id"]] = pts

data = {"events": events, "clusters": list(clusters.values()), "curves": curves}
blob = json.dumps(data, ensure_ascii=True).replace("</", "<\\/")

tpl = open(os.path.join(HERE, "template.html"), encoding="utf-8").read()
css = open(os.path.join(LEAFLET, "leaflet.css"), encoding="utf-8").read()
js = open(os.path.join(LEAFLET, "leaflet.js"), encoding="utf-8").read().replace("</script", "<\\/script")
out = tpl.replace("/*LEAFLET_CSS*/", css).replace("/*LEAFLET_JS*/", js).replace("/*DATA*/", blob)
for sub in ("docs", os.path.join("service", "static")):
    os.makedirs(os.path.join(FINAL, sub), exist_ok=True)
    dest = os.path.join(FINAL, sub, "index.html")
    open(dest, "w", encoding="utf-8").write(out)
    print("wrote", dest, f"{len(out) // 1024} KB")
print(len(events), "events,", len(clusters), "clusters, curves:", list(curves))
