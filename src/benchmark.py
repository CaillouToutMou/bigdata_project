"""Measure the alternatives: the same job in Spark, DuckDB and pandas, at 1x and 100x scale.

Job = read race results CSV, keep starters, find each race winner's grid slot,
join races, pole-win rate per decade (Indianapolis excluded).
The 100x file replicates the results with shifted raceIds (2.8 M rows, about 415 MB).
Inputs are copied to the local disk of the pod so the timings compare engines, not the network.

Usage: python benchmark.py [--runs 3] [--scales 1,100]
"""

import argparse
import csv
import os
import statistics
import subprocess
import time

import duckdb

from common import BRONZE, RAW_FILES, log

WORK = os.environ.get("BENCH_DIR", "/tmp/f1_bench")


def duck():
    con = duckdb.connect()
    con.sql("SET threads = 2")
    con.sql("SET memory_limit = '1GB'")
    con.sql("SET preserve_insertion_order = false")
    return con

OUT_CSV = os.path.join(os.path.dirname(__file__), "..", "evidence", "benchmark_results.csv")


def fetch_inputs():
    os.makedirs(WORK, exist_ok=True)
    for key in ("results", "races"):
        dst = f"{WORK}/{RAW_FILES[key]}"
        if os.path.exists(dst):
            continue
        src = f"{BRONZE}/{RAW_FILES[key]}"
        if src.startswith("s3a://"):
            subprocess.run(["aws", "s3", "--profile", "default", "cp",
                            src.replace("s3a://", "s3://"), dst], check=True)
        else:
            subprocess.run(["cp", src.replace("file://", ""), dst], check=True)


def make_scaled(factor):
    src = f"{WORK}/{RAW_FILES['results']}"
    if factor == 1:
        return src, f"{WORK}/{RAW_FILES['races']}"
    res, races = f"{WORK}/results_x{factor}.csv", f"{WORK}/races_x{factor}.csv"
    if not os.path.exists(res):
        con = duck()
        con.sql(f"""COPY (SELECT * REPLACE (CAST(raceId AS BIGINT) + k * 100000 AS raceId)
                   FROM read_csv('{src}', header=true, all_varchar=true) , range({factor}) t(k))
                   TO '{res}' (HEADER)""")
        con.sql(f"""COPY (SELECT * REPLACE (CAST(id AS BIGINT) + k * 100000 AS id)
                   FROM read_csv('{WORK}/{RAW_FILES['races']}', header=true, all_varchar=true), range({factor}) t(k))
                   TO '{races}' (HEADER)""")
    return res, races


def run_duckdb(res, races):
    con = duck()
    return con.sql(f"""
        SELECT (r.year // 10) * 10 AS decade, count(*) AS races,
               avg(CASE WHEN r.gridPositionNumber = 1 THEN 1.0 ELSE 0.0 END) AS pole_win_rate
        FROM read_csv('{res}', header=true) r JOIN read_csv('{races}', header=true) ra ON ra.id = r.raceId
        WHERE r.positionNumber = 1 AND NOT r.sharedCar AND ra.grandPrixId <> 'indianapolis'
        GROUP BY ALL ORDER BY decade""").fetchall()


def run_pandas(res, races):
    import pandas as pd
    r = pd.read_csv(res, usecols=["raceId", "year", "positionNumber", "sharedCar", "gridPositionNumber"])
    ra = pd.read_csv(races, usecols=["id", "grandPrixId"])
    w = r[(r.positionNumber == 1) & (~r.sharedCar.astype(bool))].merge(ra, left_on="raceId", right_on="id")
    w = w[w.grandPrixId != "indianapolis"]
    w["decade"] = w.year // 10 * 10
    return w.groupby("decade").agg(races=("raceId", "size"),
                                   pole_win_rate=("gridPositionNumber", lambda g: (g == 1).mean()))


def run_spark(spark, res, races):
    from pyspark.sql import functions as F
    r = spark.read.csv(f"file://{res}", header=True, inferSchema=False)
    ra = spark.read.csv(f"file://{races}", header=True).select("id", "grandPrixId")
    return (r.filter((F.col("positionNumber") == "1") & (F.col("sharedCar") == "false"))
            .join(ra, r.raceId == ra.id).filter(F.col("grandPrixId") != "indianapolis")
            .groupBy((F.floor(F.col("year").cast("int") / 10) * 10).alias("decade"))
            .agg(F.count("*").alias("races"),
                 F.avg((F.col("gridPositionNumber") == "1").cast("double")).alias("pole_win_rate"))
            .orderBy("decade").collect())


def timed(fn, runs):
    times = []
    for _ in range(runs):
        t0 = time.perf_counter()
        fn()
        times.append(time.perf_counter() - t0)
    return statistics.median(times), min(times)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--scales", default="1,100")
    args = ap.parse_args()
    fetch_inputs()

    from pyspark.sql import SparkSession
    t0 = time.perf_counter()
    spark = (SparkSession.builder.appName("f1-benchmark").master("local[2]")
             .config("spark.sql.shuffle.partitions", "4").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    spark_start = time.perf_counter() - t0
    log(f"Spark session start-up (paid once per job): {spark_start:.2f} s, cpus used=2 (node has {os.cpu_count()}), duckdb threads=2 memory_limit=1GB")

    rows = [("spark_session_startup", "-", round(spark_start, 3), round(spark_start, 3), "-")]
    for factor in [int(x) for x in args.scales.split(",")]:
        res, races = make_scaled(factor)
        size_mb = os.path.getsize(res) / 1e6
        log(f"scale x{factor}: results file {size_mb:.1f} MB")
        for engine, fn in [("duckdb", lambda: run_duckdb(res, races)),
                           ("pandas", lambda: run_pandas(res, races)),
                           ("spark_local", lambda: run_spark(spark, res, races))]:
            med, best = timed(fn, args.runs)
            log(f"  {engine:<12} median {med:7.2f} s   best {best:7.2f} s")
            rows.append((engine, f"x{factor}", round(med, 3), round(best, 3), round(size_mb, 1)))
    spark.stop()

    with open(OUT_CSV, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["engine", "scale", "median_s", "best_s", "input_mb"])
        w.writerows(rows)
    log(f"written {os.path.abspath(OUT_CSV)}")


if __name__ == "__main__":
    main()
