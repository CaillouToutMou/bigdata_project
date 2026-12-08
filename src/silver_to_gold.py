"""Silver -> gold: how strongly does the starting grid decide the race?

Per race:
  winner_grid  grid slot of the winner
  rho          Spearman rank correlation between grid and finishing order,
               classified finishers with a known grid only, races with >= 3 of them
Then aggregated by season, by decade and by circuit type (Indianapolis 500 excluded).
"""

from pyspark.sql import Window
from pyspark.sql import functions as F

from common import GOLD, SILVER, Timer, log, spark_session


def per_race(starts):
    winners = starts.filter("is_winner").select(
        "raceId", F.col("grid").alias("winner_grid"), F.col("driverId").alias("winner")
    )
    fin = starts.filter("finished_classified AND grid IS NOT NULL")
    w = Window.partitionBy("raceId")
    # Ranks inside the subset of classified finishers with a known grid.
    # Ties (several pit-lane starters share the imputed slot) get the average rank.
    fin = (
        fin.withColumn("r_grid", F.rank().over(w.orderBy("grid"))
                       + (F.count("*").over(Window.partitionBy("raceId", "grid")) - 1) / 2.0)
        .withColumn("r_fin", F.row_number().over(w.orderBy("finish_position")))
    )
    rho = fin.groupBy("raceId").agg(
        F.count("*").alias("n_finishers"),
        F.sum((F.col("r_grid") - F.col("r_fin")) ** 2).alias("sum_d2"),
    ).withColumn(
        "rho",
        F.when(F.col("n_finishers") >= 3,
               1 - 6 * F.col("sum_d2") / (F.col("n_finishers") * (F.col("n_finishers") ** 2 - 1))),
    )
    race_info = starts.groupBy("raceId", "year", "decade", "circuit_type", "is_indy500", "grandPrixId") \
        .agg(F.count("*").alias("n_starters"))
    return (
        race_info.join(winners, "raceId", "left").join(rho, "raceId", "left")
        .select("raceId", "year", "decade", "circuit_type", "is_indy500", "grandPrixId",
                "n_starters", "n_finishers", "winner", "winner_grid", "rho")
    )


def summarise(races, *keys):
    known = F.col("winner_grid").isNotNull()
    return (
        races.groupBy(*keys)
        .agg(
            F.count("*").alias("races"),
            F.sum(known.cast("int")).alias("races_with_winner_grid"),
            F.round(F.avg(F.when(known, (F.col("winner_grid") == 1).cast("double"))), 4).alias("pole_win_rate"),
            F.round(F.avg(F.when(known, (F.col("winner_grid") <= 3).cast("double"))), 4).alias("top3_grid_win_rate"),
            F.round(F.avg(F.when(known, (F.col("winner_grid") > 5).cast("double"))), 4).alias("win_from_p6_or_lower_rate"),
            F.round(F.avg("winner_grid"), 2).alias("avg_winner_grid"),
            F.max("winner_grid").alias("worst_winning_grid"),
            F.round(F.avg("rho"), 4).alias("avg_spearman_grid_vs_finish"),
            F.round(F.avg("n_starters"), 1).alias("avg_starters"),
        )
        .orderBy(*keys)
    )


def main():
    spark = spark_session("f1-silver-to-gold")
    with Timer("silver to gold"):
        starts = spark.read.parquet(f"{SILVER}/starts")
        races = per_race(starts).cache()
        log(f"races in silver: {races.count()}, Indianapolis 500 excluded: "
            f"{races.filter('is_indy500').count()}")
        f1 = races.filter("NOT is_indy500")

        outputs = {
            "race_level": races,
            "by_decade": summarise(f1, "decade"),
            "by_circuit_type": summarise(f1, "circuit_type"),
            "by_decade_and_circuit_type": summarise(f1, "decade", "circuit_type"),
            "by_season": summarise(f1, "year"),
        }
        for name, df in outputs.items():
            df.write.mode("overwrite").parquet(f"{GOLD}/{name}")
            # small CSV copy, readable from the Onyxia file explorer
            df.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{GOLD}/csv/{name}")

    log("gold/by_decade:")
    outputs["by_decade"].show(20, truncate=False)
    log("gold/by_circuit_type:")
    outputs["by_circuit_type"].show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
