# Presentation video script: 10 min talk + 4 min demo (about 14 min)

Narration is in English; [stage directions] are in Korean. Slide numbers refer to
`Semiconductor_Supply_Chain_Radar.pptx`. At about 150 words per minute, each block below is sized
to its time budget. If you run long, cut the sentences marked (optional).

## Before recording

- 터미널 글자 크게. 연결 문자열, 이메일이 화면에 안 보이게.
- 스트리밍 초기화: `rm -rf out/stream_ckpt out/stream_results.csv data/stream_in`, 그리고 MongoDB `gdelt_signal` 비우기.
- `service/app.py` 실행 중, 브라우저에 `http://127.0.0.1:8080` 열어 두기.
- 터미널 2개 (둘 다 `MONGODB_URI` 설정, ADC는 프로젝트 소유자 계정).
- 예비: 데모가 막힐 때를 위해 Live 탭, Replay 탭, Airflow 성공 로그를 미리 스크린샷으로 저장.

## 0:00 Slides 1-2: the problem (75 s)

"Hello, I'm Jiwon Choi. This is my final project for Scalable Data Systems and AI Pipelines: an early warning system for semiconductor supply chains.

Let me start with the problem. Advanced chip production is highly concentrated in Taiwan. A widely repeated estimate is about 90 percent of leading-edge chips, although I did not confirm a primary source. When a large earthquake hits, procurement and supply-chain risk teams at electronics makers hear about it from scattered news, and then work out by hand which suppliers and sites are exposed.

In April 2024 a magnitude 7.4 earthquake near Hualien led TSMC to evacuate some areas and pause some plants, with a reported loss of roughly 3 billion Taiwan dollars after insurance. After a January 2025 quake, TrendForce estimated 25,000 to 30,000 wafers were damaged at one fab. In those first hours, buyers decide whether to expedite orders or look for alternates, so a late or wrong answer is expensive.

My question is concrete: how much earlier than the news can a data pipeline raise an alert, and how often does it raise a false one? I measure this by replaying real Taiwan earthquakes."

## 1:15 Slide 3: pipeline (105 s)

"The system has two sides.

On the news side, a collector reads GDELT, a global news database that publishes a new file every 15 minutes, and copies each file unchanged into a cloud storage bucket. It is idempotent: the file name is the key, so running it twice gives the same result. Spark Structured Streaming then processes each file as it arrives and counts articles that carry an earthquake theme and a Taiwan location. Those counts go to MongoDB.

On the alert side, the trigger is the USGS earthquake catalog, because it publishes much sooner than the news. I keep a table of fab sites in MongoDB with a geospatial index. A simple tier rule compares the epicenter with each fab cluster: for a magnitude 7 or higher, HIGH within 150 kilometers and LOW within 300; for magnitude 6, 75 and 150; for magnitude 5, 30 and 75. Alerts are stored under a schema contract, and I compute the key counts twice, once in MongoDB and once in Spark SQL, to check they agree.

A live USGS path sends events through Pub/Sub to a consumer that writes idempotent upserts. Airflow runs the backfill and the evaluation, and its last task fails if the two counts disagree. The dashed boxes, an agent brief, a graph database and a Cloud Run collector, are designed but not built."

## 3:00 Slide 4: data and scale (60 s)

"I collected 2,113 GDELT files over 34 days, about 9 gigabytes zipped and an estimated 48 gigabytes unzipped. The USGS catalog gives eight labeled Taiwan earthquakes, three of which I replay. The fab table has 14 sites in 10 clusters from public company pages. I checked the Taiwan coordinates; the Korean rows are not verified. It is a proxy, not any company's real supplier list.

On the big-data requirement: the streaming path is implemented, both as a replay and connected to my live collector. The full GDELT archive since 2015 is about 2 terabytes zipped by my estimate, and I did not process all of it. I want to be clear about that difference."

## 4:00 Slide 5: exploratory analysis (75 s)

"Four findings from the exploratory analysis. First, my collector ran on a laptop, so most days have fewer than 96 files, about 70 percent coverage.

Second, article volume follows a daily cycle: about 700 articles per file at 4 to 9 UTC and about 1,500 at 15 to 20 UTC. An overnight earthquake gets a weaker news signal.

Third, geography is coarse. Over half of location mentions are country-level and 22 percent of articles have no location at all. So I use the USGS epicenter, not article geocoding, to judge exposure.

Fourth, earthquake-themed articles are only 0.45 percent of the sample, and 16 percent of those are Taiwan-located. The top sources are concentrated and include syndicated copies."

## 5:15 Slide 6: how late is the news? (75 s)

"This is the main result. For all three replayed earthquakes, no Taiwan earthquake article appeared before the origin time, and the first one showed up 47, 58 and 70 minutes later. If USGS publishes within 5 to 20 minutes, an alert based on it would have come 27 to 65 minutes earlier. That delay is an assumption; I have not measured it yet.

The reaction depends heavily on magnitude: up to 90 articles per file for the magnitude 7.4 quake, but at most 11 for the two moderate ones. Two caveats: each point is a 15-minute file, so times carry plus or minus 15 minutes, and I assume a file is usable at its time stamp, which is optimistic."

## 6:30 Slide 7: false alarms (75 s)

"A detector is only useful if it does not cry wolf, so I ran it over 1,781 quiet files across 26 days. Alerting on a single article fired on 53 unrelated files, about two a day. These were articles about Nvidia sanctions or a referendum that mention Taiwan and happen to carry an earthquake-related tag. Requiring five articles fired on none.

The cost is that the moderate January 2025 quake is detected at 133 minutes instead of 58. And one honest caveat: no big Taiwan earthquake happened during these 26 days, so this says little about how the rule behaves on moderate quakes."

## 7:45 Slide 8: tier rule versus a plain LLM (75 s)

"Now the alert rule. Looking only at HIGH alerts, it caught two of the three events with reported impact and raised no HIGH alert on the four where no impact was found. It missed the December 2025 event, where the rule gave LOW. If I also count LOW, it catches all three but also alerts on all four no-impact events, so LOW is not very informative.

As a baseline I gave a plain Claude chat only the magnitude and coordinates and asked it to rate each fab cluster. At event level it gave the same answer as the rule, and it agreed on 34 of 42 cluster ratings. I ran it once. So I do not claim better accuracy. The value of the pipeline is that it detects events automatically, gives deterministic output, and leaves a distance table anyone can audit. The thresholds are an untuned first draft, and with eight events, tuning them would overfit."

## 9:00 Slide 9: checks (45 s)

"The course asks for key numbers computed two ways. I did this four times. Alert counts in MongoDB versus Spark SQL: seven counts, zero differences. The streaming job versus a batch script on the April 2024 replay: 29 files, zero differences. A plain Python loop versus Spark for per-file counts: zero differences. And Python distances versus MongoDB's geospatial query: about 0.1 percent apart because of the earth-radius constant. This shows the plumbing is consistent. It does not show that the tier rule is right."

## 9:45 Slide 11: limits (15 s) (optional if short on time)

"The limits: three replayed and eight labeled events, so no statistics; USGS delay assumed; thresholds untuned; collection on a laptop. Now the demo."

## 10:00 Demo, about 4 minutes (Slide 10 then live screens)

[화면: 터미널 2개와 브라우저를 나란히. 먼저 슬라이드 10을 15초 보여 준다.]

1. (20 s) [브라우저 Live 탭] "This is the live view. Panel one is data collection: the latest GDELT file and files collected per day. Panel three shows USGS events and which fab clusters they affect. Panel two is the news detector, which is empty until I start the stream."
2. (20 s) [터미널 1: `python3 spark_stream_gkg.py --mongo`] "In terminal one I start the Spark streaming job. It watches a folder for new files."
3. (60 s) [터미널 2: `python3 stream_feeder.py --start 20240402230000 --end 20240403060000 --delay 3`] "In terminal two I replay the April 2024 earthquake, one file every three seconds, as if it were arriving live. The quake happened at 23:58 UTC. [Live 탭 곡선을 가리키며] For the first files there is nothing. At 00:45, 47 minutes after the quake, the count jumps to 13 and the first alert fires. [곡선이 올라가는 동안] The curve keeps rising to 90 articles."
4. (30 s) [Live 탭 3번 패널] "The USGS path is wired the same way. This earlier magnitude 5.3 event went through Pub/Sub and the consumer into MongoDB. No fab cluster was in range, so there is no alert, which is the correct answer. A real HIGH event would show up here with the clusters and its measured publication delay."
5. (75 s) [Replay 탭 E1 선택] "In replay mode I pick an earthquake and see the alert radii and which fab clusters fall inside. [E6 선택] In January 2025 the epicenter was near Tainan, so Tainan and Kaohsiung are HIGH. [What-if 켜고 지도 클릭, 규모 슬라이더 조작] I can move the epicenter or change the magnitude and the tiers recompute. [E1에서 USGS 지연 슬라이더] And this slider shows how many minutes an alert at a given USGS delay beats the news."
6. (20 s) [정지 이미지: Airflow `state=success` 로그] "Airflow ran the backfill and evaluation end to end, including the gate that fails if the two counts disagree."

## 14:00 Closing (15 s)

"To be clear, the earthquake in the demo is a replay of stored files. The stream itself also runs on the live collector (show the [live] feeder line and a new batch from the current 15-minute file, about 20 s), but no real earthquake happened while I tested. Next steps are Cloud Run with a scheduler, measuring the real USGS delay when a quake happens, and an agent brief. Code, README and the dashboard are on GitHub. Thank you."
