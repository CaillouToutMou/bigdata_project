"""Bronze (raw F1DB CSV on S3) -> silver (one cleaned row per car that started a race).

Every cleaning rule is counted and written to silver/quality_report so the numbers quoted
in the report come from the run itself.
"""

from pyspark.sql import Window
from pyspark.sql import functions as F

from common import BRONZE, RAW_FILES, SILVER, Timer, log, spark_session
from schemas import SCHEMAS

NON_STARTERS = ["DNQ", "DNPQ", "DNS", "EX", "DNP"]


def read_raw(spark, name):
    df = (
        spark.read.option("header", True)
        .option("enforceSchema", False)  # header names are checked against the schema
        .option("mode", "FAILFAST")  # a malformed row stops the run instead of becoming null
        .schema(SCHEMAS[name])
        .csv(f"{BRONZE}/{RAW_FILES[name]}")
    )
    return df


def main():
    spark = spark_session("f1-bronze-to-silver")
    quality = []  # (rule, rows_affected, action)

    with Timer("read bronze"):
        results = read_raw(spark, "results").cache()
        races = read_raw(spark, "races").cache()
        n_raw = results.count()
        log(f"bronze rows: results={n_raw} races={races.count()}")

    with Timer("clean"):
        # 1. Entries that never took the start (did not qualify, did not start, excluded...)
        non_starters = results.filter(F.col("positionText").isin(NON_STARTERS))
        quality.append(("non_starter_entries " + "/".join(NON_STARTERS),
                        non_starters.count(), "dropped"))
        df = results.filter(~F.col("positionText").isin(NON_STARTERS))

        # 2. Shared cars (1950s): the relief driver gets his own row with no grid position.
        #    The car is already represented by the driver who started it.
        relief = df.filter(F.col("sharedCar"))
        quality.append(("shared_car_relief_driver_rows", relief.count(), "dropped"))
        df = df.filter(~F.col("sharedCar") | F.col("sharedCar").isNull())

        # 3. Pit-lane starts: gridPositionText = 'PL' and gridPositionNumber is null.
        #    Imputed as starting behind the last car on the grid.
        w_race = Window.partitionBy("raceId")
        df = df.withColumn("max_grid", F.max("gridPositionNumber").over(w_race))
        pl = df.filter(F.col("gridPositionText") == "PL")
        quality.append(("pit_lane_starts_grid_null", pl.count(), "grid imputed = last grid slot + 1"))
        df = (
            df.withColumn("grid_imputed", F.col("gridPositionText") == "PL")
            .withColumn(
                "grid",
                F.when(F.col("gridPositionText") == "PL", F.col("max_grid") + 1)
                .otherwise(F.col("gridPositionNumber")),
            )
            .drop("max_grid")
        )

        # 4. Starters with no grid position recorded at all (mostly 1950s and 1984)
        no_grid = df.filter(F.col("grid").isNull())
        quality.append(("starters_without_grid_position", no_grid.count(), "kept, excluded from grid metrics"))

        # 5. Same driver twice in one race (drove two cars, 1950s)
        dup = (
            df.groupBy("raceId", "driverId").count().filter("count > 1")
            .agg(F.coalesce(F.sum(F.col("count") - 1), F.lit(0)).alias("n")).first()["n"]
        )
        quality.append(("same_driver_two_cars_extra_rows", int(dup), "kept: each car is a separate starter"))

        # 6. Races with more than one classified winner after cleaning (should be 0)
        multi_winner = (
            df.filter(F.col("positionNumber") == 1).groupBy("raceId").count()
            .filter("count > 1").count()
        )
        quality.append(("races_with_multiple_winners_after_cleaning", multi_winner, "must be 0"))

        # 7. Indianapolis 500 (1950-1960): championship round, but a separate series
        #    with almost no F1 regulars. Flagged, excluded from gold by default.
        indy_rows = df.join(races.select(F.col("id").alias("raceId"), "grandPrixId"), "raceId") \
            .filter(F.col("grandPrixId") == "indianapolis").count()
        quality.append(("indianapolis_500_rows", indy_rows, "flagged is_indy500, excluded from gold"))

        # 8. Not classified (NC) / disqualified (DSQ): started but no finishing position
        for code in ["NC", "DSQ", "DNF"]:
            quality.append((f"{code.lower()}_rows_no_position",
                            df.filter(F.col("positionText") == code).count(),
                            "kept as starters, excluded from finishing-order metrics"))

        races_sel = races.select(
            F.col("id").alias("raceId"), "date", "grandPrixId", "circuitId",
            F.col("circuitType").alias("circuit_type"),
            (F.col("grandPrixId") == "indianapolis").alias("is_indy500"),
        )
        silver = (
            df.join(races_sel, "raceId", "left")
            .withColumn("decade", (F.floor(F.col("year") / 10) * 10).cast("int"))
            .withColumn("finished_classified", F.col("positionNumber").isNotNull())
            .withColumn("is_winner", F.col("positionNumber") == 1)
            .select(
                "raceId", "year", "decade", "round", "date", "grandPrixId", "circuitId",
                "circuit_type", "is_indy500", "driverId", "constructorId",
                "grid", "grid_imputed", "gridPositionText",
                F.col("positionNumber").alias("finish_position"), "positionText",
                "finished_classified", "is_winner", "laps", "points", "reasonRetired",
            )
        )
        orphan = silver.filter(F.col("circuit_type").isNull()).count()
        quality.append(("results_without_matching_race", orphan, "must be 0"))

    with Timer("write silver"):
        n_silver = silver.count()
        silver.write.mode("overwrite").partitionBy("decade").parquet(f"{SILVER}/starts")
        q = spark.createDataFrame(quality, "rule string, rows_affected long, action string")
        q.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{SILVER}/quality_report")

    log(f"silver/starts written: {n_silver} rows (from {n_raw} raw rows)")
    for rule, n, action in quality:
        log(f"quality | {rule:<45} | {n:>6} | {action}")
    spark.stop()


if __name__ == "__main__":
    main()
