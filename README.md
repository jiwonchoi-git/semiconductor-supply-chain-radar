# Supply-Chain Disruption Early Warning for Semiconductor Manufacturers

Individual final project, *Scalable Data Systems and AI Pipelines* (UChicago MS ADSP). Jiwon Choi.

**Live demo (public, no login): https://radar-dashboard-974333615721.us-central1.run.app**

Tabs: *Live* (data collection, news detector, USGS events), *Replay* (pick a Taiwan earthquake, see alert radii and exposed fab clusters; What-if mode), *Results*. The page runs on Cloud Run and reads MongoDB Atlas through a read-only user. It may take a few seconds to start (scale to zero), and the Live tab can be sparse when my collector is not running.

**Problem.** Procurement and supply-chain risk teams at electronics makers learn about a Taiwan earthquake from scattered news, then work out by hand which fabs are exposed. This project turns a public earthquake feed and a global news stream into a ranked list of exposed fab clusters, and measures how much earlier that is than waiting for the news.

**Headline result (three replayed Taiwan earthquakes).** News (GDELT) first showed a Taiwan quake story 47, 58 and 70 minutes after the origin time. An alert driven by the USGS catalog would have fired 27 to 65 minutes earlier, assuming USGS publishes within 5 to 20 minutes. Requiring at least 5 Taiwan quake articles in a 15-minute GDELT file gave 0 false alarms in 1,781 quiet files; the naive "at least 1 article" keyword rule gave 53 false files (about 2 per day).

**Interactive dashboard:** open `docs/index.html` in a browser (or the GitHub Pages link once enabled). Pick an earthquake, switch on What-if to move the epicenter and change the magnitude, and see how the alert tiers and the news-versus-USGS lead time change.

**Live view (Cloud Run service).** `service/` holds a small read-only Flask app that serves the same page plus `GET /api/status`. Its Live tab shows, on one screen: (1) data collection (latest GDELT file and files per day, from GCS), (2) earthquake news detection (Taiwan quake articles per streamed file, from MongoDB `gdelt_signal`), (3) supply-chain alerts from the USGS path (MongoDB `usgs_events` and `live_alerts`). It runs locally (`python3 service/app.py`) and is deployed on Cloud Run: https://radar-dashboard-974333615721.us-central1.run.app (see `service/README.md`; the service may be taken offline after grading). On the static GitHub Pages version the Live tab is hidden because there is no API.

## Pipeline

```mermaid
flowchart LR
  G[GDELT GKG<br/>15-min files] --> P[gdelt_poller.py]
  P --> R[(GCS raw bucket<br/>bronze)]
  R --> FD[stream_feeder.py<br/>unzip + replay]
  FD --> SS[Spark Structured Streaming<br/>spark_stream_gkg.py]
  R --> SB[Spark batch +<br/>Python analyses]
  SS --> SIG[(MongoDB<br/>gdelt_signal)]
  U[USGS catalog<br/>event_labels_draft.csv] --> T[tier_replay.py<br/>tier rule]
  UF[USGS feed<br/>usgs_poller.py] --> PS[(Pub/Sub<br/>quake-events)]
  PS --> CO[alert_consumer.py<br/>same tier rule] --> LA[(MongoDB<br/>live_alerts)]
  AF{{Airflow DAGs<br/>backfill + evaluation}} -.-> R
  S[(MongoDB sites<br/>2dsphere index)] --> T
  T --> AL[(MongoDB alerts<br/>jsonSchema)]
  AL --> CK{{ask it twice:<br/>MQL vs Spark SQL}}
  SB --> EV[event_detection.py<br/>quiet_check.py<br/>eda_gkg.py]
  AL -.-> AG[LLM agent / MCP brief]:::planned
  AL -.-> DB[map dashboard]:::planned
  classDef planned stroke-dasharray: 5 5,color:#888,stroke:#888;
```

Dashed boxes are designed but not built (see *Status*).

Class tools used: Google Cloud Storage (ingest/raw), Spark (batch and Structured Streaming), MongoDB Atlas (documents, `$jsonSchema`, geospatial `$geoNear`).

## Data

| Source | Role | Scale in this project |
|---|---|---|
| GDELT 2.0 GKG (data.gdeltproject.org/gdeltv2) | news stream, one file every 15 min | 2,113 files collected (34 days live collection plus three event windows), about 9 GB zipped / about 48 GB unzipped (estimate from a 25% sample) |
| USGS earthquake catalog (earthquake.usgs.gov/fdsnws) | physical trigger: origin time, magnitude, epicenter | 8 labeled Taiwan events |
| Fab site table (`fab_sites_v2.csv`) | 14 sites in 10 clusters from public company pages | Taiwan coordinates checked; Korean rows not verified |

Big-data rule: the streaming path is implemented (file-by-file Structured Streaming, replayed). The size path is partly an estimate: the full GDELT 2015-onward archive is roughly 2 TB zipped (my estimate); I processed about 48 GB unzipped.

## Results

**1. GDELT lags the earthquake.** First file with Taiwan-located quake articles, minutes after the USGS origin time:

| Event | Magnitude (USGS) | First article (>=1) | >=5 articles | Lead of a USGS alert (assumed USGS latency 5-20 min) |
|---|---|---|---|---|
| E1 Hualien, 2024-04-02 | 7.4 | 46.8 min | 46.8 min | 27-42 min |
| E6 Tainan, 2025-01-20 | 6.0 | 58 min | 133 min | 38-53 min |
| E8 Yilan, 2025-12-27 | 6.6 | 70 min | 70 min | 50-65 min |

![GDELT reaction](eda_events.png)

Lead time is limited by the 15-minute file grid (about +/-15 min) and assumes a file is usable at its stamp time. Origin times for E6 and E8 are minute-resolution.

**2. False alarms on quiet days** (1,781 files, 26 days, no M6+ Taiwan quake in the window): rule ">= 1 article" fired on 54 files, one of which coincided with a real M5.3 quake; ">= 5" and ">= 10" fired on none.

**3. Tier rule on all labeled events** (HIGH = within a magnitude-scaled radius of a fab cluster). Highest alert per event vs reported impact:

| Rule | Catches reported impact | False alerts on "no impact found" events |
|---|---|---|
| HIGH only | 2 of 3 (E1, E6; misses E8) | 0 of 4 |
| LOW or higher | 3 of 3 | 4 of 4 |

The thresholds are a first-draft table that I did not tune against these results; with 8 events, tuning would overfit. "No impact found" labels come from a single web search each and are weak evidence.

**4. Plain-LLM baseline.** A fresh Claude chat was given magnitude and coordinates only (no date or place names) and asked to rate each fab cluster. At event level it matched the tier rule on all 7 events; at cluster level it agreed on 34 of 42 cells. So the pipeline's advantage is not accuracy on these events. It is automatic detection (the LLM only answers when handed an event), determinism, an auditable distance table, and speed. Single LLM run; not repeated.

**5. Checks computed twice.**

| Check | Result |
|---|---|
| Alert counts, MQL on MongoDB vs Spark SQL on CSV | 7 counts compared, 0 differ |
| Streaming job vs batch script, E1 replay | 29 files compared, 0 differ |
| Python vs Spark per-file counts (April 2024) | 29 files, 0 differ |
| Python haversine vs MongoDB `$geoNear` distances | about 0.1% apart (earth-radius constant) |

## Exploratory data analysis

![coverage](eda_coverage.png)
![rows by hour](eda_rows_hour.png)
![location types](eda_loctypes.png)

- Live collection ran from a laptop, so most days have fewer than 96 files (the motivation for a Cloud Run + Scheduler design).
- Articles per file follow a daily cycle (about 700 at 04-09 UTC, about 1,500 at 15-20 UTC), so overnight events produce a weaker news signal.
- Reaction depends strongly on magnitude: up to 90 Taiwan quake articles per file for M7.4, but at most 7 and 11 for M6.0 and M6.6.
- About 54% of location mentions are country-level and 22% of articles have no location, so article geocoding is too coarse for site-level exposure; USGS epicenters are used instead.
- Only 0.45% of articles carry an earthquake theme; 16% of those are Taiwan-located. Top sources skew toward a few outlets and syndicated copies.
- 58 of 529 sampled files hold under half their hour's median article count (cause not checked).

## Run it

```bash
export MONGODB_URI="..."          # never commit this
gcloud auth application-default login

python3 gdelt_poller.py --loop                          # collect to GCS
python3 gdelt_poller.py --backfill 20240402230000 20240403060000
python3 load_sites.py                                   # fab sites -> MongoDB
python3 event_detection.py                              # GDELT lag for E1, E6, E8
python3 quiet_check.py                                  # false-alarm check
python3 tier_replay.py                                  # tier rule on labeled events
python3 load_alerts.py                                  # alerts -> MongoDB, count twice
python3 eda_gkg.py --every 4

# live USGS path: one-time setup, then two terminals
gcloud services enable pubsub.googleapis.com
gcloud pubsub topics create quake-events
gcloud pubsub subscriptions create quake-events-sub --topic quake-events
python3 usgs_poller.py --dry-run --once --lookback-hours 720   # preview
python3 usgs_poller.py                                         # terminal 1: poll every 60 s
python3 alert_consumer.py                                      # terminal 2: tier + MongoDB

# streaming replay (two terminals)
python3 spark_stream_gkg.py
python3 stream_feeder.py --start 20240402230000 --end 20240403060000 --delay 3

# streaming on the live collector (three terminals; --mongo needs a read-write MONGODB_URI)
python3 gdelt_poller.py --loop                          # A: collector, new file every 15 min
python3 spark_stream_gkg.py --mongo                     # B: Structured Streaming -> radar.gdelt_signal
python3 stream_feeder.py --live --catchup 4             # C: unzips new GCS files into data/stream_in
```

Requires Python 3, Java 17, PySpark 3.5, pymongo, google-cloud-storage, matplotlib.

## Status and changes from the proposal

| Item | Status |
|---|---|
| GDELT ingestion to GCS, backfill, idempotent by file name | done (runs on a laptop loop, not Cloud Run) |
| MongoDB sites, alerts, `$jsonSchema`, geo queries | done |
| Spark batch and Structured Streaming | done. Replay of stored files, and connected to the live collector (`stream_feeder.py --live`): on 2026-12-11 a newly collected file (`20261211114500`) was fed 11:46:52 UTC and processed as the next micro-batch; no Taiwan quake articles at the time, so no live alert has been observed |
| Lead-time, false-alarm, tier, LLM-baseline evaluation | done, small sample (3 to 8 events) |
| USGS live poller, Pub/Sub, alert consumer | built (`usgs_poller.py`, `alert_consumer.py`); verified end to end on one backlog event (M5.3, 2026-11-25: no cluster in range) and re-run to confirm no duplicates. No live earthquake was observed yet, so the measured USGS publication delay has no sample. The replay evaluation still uses hand-labeled events. |
| Airflow DAGs (backfill, evaluation, daily quiet-day check) | built (`dags/radar_dags.py`); `airflow dags test gdelt_backfill_eval` ran end to end in about 90 s, including the MQL vs Spark SQL gate. Run by hand, not on a schedule |
| Interactive replay dashboard (`docs/index.html`) | built: map of epicenter, alert radii and fab clusters per event; What-if mode (move the epicenter, change the magnitude); news-vs-USGS timing chart with adjustable threshold and USGS delay. Static page over the replay results, not connected to the live database |
| Live dashboard service on Cloud Run (`service/`) | deployed at https://radar-dashboard-974333615721.us-central1.run.app (scale to zero, max 2 instances, read-only MongoDB user via Secret Manager, 30 s response cache). Verified: all three Live panels read real data (GCS file counts, streamed `gdelt_signal`, `usgs_events`). The collector itself still runs on a laptop. The Atlas network entry that lets Cloud Run connect is temporary |
| Neo4j graph, LangGraph/MCP agent | not built |

## Limitations

- Three replayed events, eight labeled; no statistical claims. Impact labels come from news reports and are weak.
- USGS publication latency is assumed (5, 10, 20 min), not measured.
- The tier thresholds are a placeholder, not calibrated.
- The earthquake demo is a replay of stored files (no quake happened during the live run); the live connection was checked on ordinary news files only. The same alert repeats on every file after the first detection (no de-duplication).
- Live collection has gaps (about 70% coverage on the days checked).
- Scope was narrowed to earthquakes per instructor feedback; storm tracks (IBTrACS) and trade flows (Comtrade) from the proposal are not used.
- The fab table is a public-information proxy, not any company's supplier list.

## Repository layout

`gdelt_poller.py` collector; `stream_feeder.py`, `spark_stream_gkg.py` streaming; `spark_gkg_exposure.py` batch Spark; `event_detection.py`, `quiet_check.py` detection evaluation; `quake_tiers.py`, `tier_replay.py` tier rule; `load_sites.py`, `load_alerts.py` MongoDB; `eda_gkg.py` EDA; `usgs_poller.py`, `alert_consumer.py` live USGS path; `dags/radar_dags.py` Airflow; `event_labels_draft.csv`, `fab_sites_v2.csv` inputs; `*.csv`, `*.png` outputs.
