"""First Spark job (batch, local): earthquake-themed GKG articles near fab clusters.

Reads unzipped GKG files, keeps earthquake-themed articles, explodes their locations,
and counts, per 15-minute file and fab cluster, the articles that mention a place within
RADIUS km of the cluster. Uses only built-in Spark functions (no Python UDFs).

Usage (from the folder that holds the data/ directory and fab_sites_v2.csv):
  python3 spark_gkg_exposure.py --gkg-dir data/gkg_tsv --sites fab_sites_v2.csv \
      --radius-km 150 --compare quake_curve.csv

Outputs: out/per_file_csv (articles per file), out/exposure_parquet (per file x cluster).
"""
import argparse
import os

from pyspark.sql import SparkSession, functions as F

QUAKE_RE = r"(EARTHQUAKE|AFTERSHOCK|TREMOR|TEMBLOR|RICHTER)"
HAVERSINE = ("2*6371.0*asin(sqrt(pow(sin(radians(slat-lat)/2),2)"
             "+cos(radians(lat))*cos(radians(slat))*pow(sin(radians(slon-lon)/2),2)))")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--gkg-dir", default="data/gkg_tsv")
    ap.add_argument("--sites", default="fab_sites_v2.csv")
    ap.add_argument("--radius-km", type=float, default=150.0)
    ap.add_argument("--country", default="TW", help="only fab clusters in this country")
    ap.add_argument("--compare", default=None, help="quake_curve.csv from quake_curve.py")
    ap.add_argument("--out", default="out")
    a = ap.parse_args()

    spark = (SparkSession.builder.master("local[*]").appName("gkg-quake-exposure")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.ui.showConsoleProgress", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    # GKG: 27 tab-separated columns, no header. quote="" turns quote handling off.
    raw = (spark.read.option("sep", "\t").option("quote", "").option("header", "false")
           .csv(os.path.join(a.gkg_dir, "*.gkg.csv")))
    arts = (raw.select(F.col("_c0").alias("rec_id"), F.col("_c1").alias("ts_str"),
                       F.col("_c4").alias("url"), F.col("_c8").alias("themes"),
                       F.col("_c10").alias("locs"))
               .withColumn("ts", F.to_timestamp("ts_str", "yyyyMMddHHmmss"))
               .withColumn("is_quake", F.col("themes").rlike(QUAKE_RE)))

    # 1) articles per 15-minute file
    per_file = (arts.groupBy("ts_str")
                .agg(F.count("*").alias("rows"),
                     F.sum(F.col("is_quake").cast("int")).alias("quake_rows"))
                .orderBy("ts_str"))
    per_file.cache()
    print(f"\n== articles per file ({per_file.count()} files) ==")
    per_file.show(40, False)
    per_file.coalesce(1).write.option("header", True).mode("overwrite").csv(f"{a.out}/per_file_csv")

    # optional cross-check against the pure-Python script (ask it twice)
    if a.compare and os.path.exists(a.compare):
        py = (spark.read.option("header", True).csv(a.compare)
              .select(F.col("timestamp_utc").alias("ts_str"),
                      F.col("rows").cast("long").alias("py_rows"),
                      F.col("quake_rows").cast("long").alias("py_quake")))
        cmp_ = per_file.join(py, "ts_str", "inner")
        bad = cmp_.filter((F.col("quake_rows") != F.col("py_quake")) | (F.col("rows") != F.col("py_rows")))
        print(f"== Spark vs quake_curve.py: {cmp_.count()} files compared, {bad.count()} differ ==")
        bad.show(20, False)

    # 2) quake articles x their mentioned locations
    quake = arts.filter(F.col("is_quake") & F.col("locs").isNotNull())
    locs = (quake.withColumn("loc", F.explode(F.split("locs", ";")))
            .withColumn("p", F.split("loc", "#"))
            .select("rec_id", "ts_str",
                    F.col("p")[1].alias("place"), F.col("p")[2].alias("country"),
                    F.col("p")[5].cast("double").alias("lat"),
                    F.col("p")[6].cast("double").alias("lon"))
            .filter(F.col("lat").isNotNull() & F.col("lon").isNotNull()))

    # 3) fab clusters (one row per cluster) and distance via broadcast join
    sites = (spark.read.option("header", True).csv(a.sites)
             .filter(F.col("country") == a.country)
             .select("cluster", F.col("lat").cast("double").alias("slat"),
                     F.col("lon").cast("double").alias("slon"))
             .groupBy("cluster").agg(F.first("slat").alias("slat"), F.first("slon").alias("slon")))
    dist = locs.crossJoin(F.broadcast(sites)).withColumn("dist_km", F.expr(HAVERSINE))
    near = dist.filter(F.col("dist_km") <= a.radius_km)

    expo = (near.groupBy("ts_str", "cluster")
            .agg(F.countDistinct("rec_id").alias("quake_articles_near"),
                 F.round(F.min("dist_km"), 1).alias("min_dist_km")))
    expo.write.mode("overwrite").parquet(f"{a.out}/exposure_parquet")

    wide = (expo.groupBy("ts_str").pivot("cluster").agg(F.first("quake_articles_near"))
            .orderBy("ts_str"))
    print(f"\n== quake articles mentioning a place within {a.radius_km:.0f} km of each cluster ==")
    wide.show(40, False)

    spark.stop()


if __name__ == "__main__":
    main()
