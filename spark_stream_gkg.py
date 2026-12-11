"""Spark Structured Streaming: detect Taiwan earthquake coverage as GKG files arrive.

Watches a folder of unzipped GKG files (filled by stream_feeder.py). One file per
micro-batch (maxFilesPerTrigger=1) ~ one 15-minute GDELT release. For each batch it counts
articles with an earthquake theme and a Taiwan location, applies the rule
(>= THRESHOLD articles -> GDELT ALERT), prints it, appends to out/stream_results.csv and,
with --mongo, upserts into MongoDB radar.gdelt_signal.

Only built-in Spark functions (no UDFs). Stop with Ctrl-C.

Usage:
  python3 spark_stream_gkg.py                 # terminal 1, start first
  python3 stream_feeder.py --start ... --end ...   # terminal 2
"""
import argparse
import csv
import os

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StringType, StructField, StructType

QUAKE_RE = r"(EARTHQUAKE|AFTERSHOCK|TREMOR|TEMBLOR|RICHTER)"
# GKG 2.1 columns 0..10 (the rest are not needed): id, date, srcType, srcName, url, counts,
# v2counts, themes, v2themes, locations, v2locations
NAMES = ["rec_id", "ts_str", "c2", "c3", "url", "c5", "c6", "c7", "themes", "c9", "locs"]
SCHEMA = StructType([StructField(n, StringType(), True) for n in NAMES])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--in-dir", default="data/stream_in")
    ap.add_argument("--threshold", type=int, default=5)
    ap.add_argument("--out", default="out/stream_results.csv")
    ap.add_argument("--checkpoint", default="out/stream_ckpt")
    ap.add_argument("--mongo", action="store_true", help="also write to MongoDB (needs MONGODB_URI)")
    a = ap.parse_args()
    os.makedirs(os.path.dirname(a.out), exist_ok=True)
    os.makedirs(a.in_dir, exist_ok=True)
    if not os.path.exists(a.out):
        with open(a.out, "w", newline="") as f:
            csv.writer(f).writerow(["file_ts", "rows", "quake_tw", "alert"])

    coll = None
    if a.mongo:
        from pymongo import MongoClient
        coll = MongoClient(os.environ["MONGODB_URI"], serverSelectionTimeoutMS=15000)["radar"]["gdelt_signal"]

    spark = (SparkSession.builder.master("local[*]").appName("gkg-stream")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.ui.showConsoleProgress", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    stream = (spark.readStream.schema(SCHEMA).option("sep", "\t").option("quote", "")
              .option("maxFilesPerTrigger", 1).csv(os.path.join(a.in_dir, "*.gkg.csv")))

    def process(batch_df, batch_id):
        n_rows = batch_df.count()
        if n_rows == 0:
            return
        file_ts = batch_df.agg(F.max("ts_str")).first()[0]
        tw = (batch_df.filter(F.col("themes").rlike(QUAKE_RE) & F.col("locs").isNotNull())
              .withColumn("loc", F.explode(F.split("locs", ";")))
              .filter(F.split("loc", "#")[2] == "TW")
              .agg(F.countDistinct("rec_id")).first()[0])
        alert = tw >= a.threshold
        with open(a.out, "a", newline="") as f:
            csv.writer(f).writerow([file_ts, n_rows, tw, int(alert)])
        if coll is not None:
            coll.update_one({"ts_str": file_ts},
                            {"$set": {"ts_str": file_ts, "rows": n_rows, "quake_tw": int(tw),
                                      "threshold": a.threshold, "alert": bool(alert)}}, upsert=True)
        mark = "  <== GDELT ALERT" if alert else ""
        print(f"[batch {batch_id}] file {file_ts}  rows={n_rows}  quake_tw={tw}{mark}", flush=True)

    q = (stream.writeStream.foreachBatch(process)
         .option("checkpointLocation", a.checkpoint).trigger(processingTime="2 seconds").start())
    print(f"watching {a.in_dir} (threshold >= {a.threshold}); Ctrl-C to stop", flush=True)
    try:
        q.awaitTermination()
    except KeyboardInterrupt:
        q.stop()
        spark.stop()


if __name__ == "__main__":
    main()
