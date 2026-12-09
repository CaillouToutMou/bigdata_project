"""Independent verification of the Spark results with DuckDB.

Different engine, different code path: the metrics are recomputed in plain SQL straight from
the raw bronze CSV files and compared with the gold Parquet written by Spark.
Also checks driver win totals against the totals published by F1DB itself (drivers.csv),
and prints a few well-known records to check by hand against Wikipedia.
Exit code 1 if any check fails.
"""

import sys

import duckdb

from common import BRONZE, GOLD, RAW_FILES, Timer, log


def duck_path(p: str) -> str:
    return p.replace("s3a://", "s3://").replace("file://", "")


RES = f"{duck_path(BRONZE)}/{RAW_FILES['results']}"
RACES = f"{duck_path(BRONZE)}/{RAW_FILES['races']}"
DRIVERS = f"{duck_path(BRONZE)}/{RAW_FILES['drivers']}"
GOLD_DECADE = f"{duck_path(GOLD)}/by_decade/*.parquet"
GOLD_RACES = f"{duck_path(GOLD)}/race_level/*.parquet"

con = duckdb.connect()
failures = 0


def check(name, sql):
    """sql must return rows of mismatches; zero rows = PASS."""
    global failures
    rows = con.sql(sql).fetchall()
    status = "PASS" if not rows else "FAIL"
    failures += bool(rows)
    log(f"{status} {name} ({len(rows)} mismatching rows)")
    for r in rows[:10]:
        log(f"      {r}")


with Timer("duckdb verification"):
    con.sql(f"""
        CREATE VIEW winners AS
        SELECT r.year, (r.year // 10) * 10 AS decade, r.raceId, r.driverId,
               r.gridPositionNumber AS grid, ra.grandPrixId
        FROM read_csv('{RES}', header = true) r
        JOIN read_csv('{RACES}', header = true) ra ON ra.id = r.raceId
        WHERE r.positionNumber = 1 AND NOT r.sharedCar
    """)

    # 1. Pole-win rate and race count per decade, recomputed from raw vs Spark gold
    check("pole_win_rate by decade: DuckDB(raw CSV) vs Spark(gold parquet)", f"""
        WITH duck AS (
            SELECT decade, count(*) AS races,
                   round(avg(CASE WHEN grid = 1 THEN 1.0 ELSE 0.0 END), 4) AS pole_win_rate,
                   max(grid) AS worst_winning_grid
            FROM winners WHERE grandPrixId <> 'indianapolis' GROUP BY decade
        )
        SELECT d.decade, d.races, s.races, d.pole_win_rate, s.pole_win_rate
        FROM duck d FULL JOIN read_parquet('{GOLD_DECADE}') s USING (decade)
        WHERE d.races IS DISTINCT FROM s.races
           OR abs(d.pole_win_rate - s.pole_win_rate) > 1e-4
           OR d.worst_winning_grid IS DISTINCT FROM s.worst_winning_grid
    """)

    # 2. Every race has exactly one winner in the gold race-level table
    check("one winner per race in gold/race_level", f"""
        SELECT raceId FROM read_parquet('{GOLD_RACES}') WHERE winner IS NULL
    """)

    # 3. Wins per driver recomputed from raw results vs totals published by F1DB
    #    (shared drives credit both drivers, so all winner rows are counted here)
    check("wins per driver: raw results vs F1DB drivers.totalRaceWins", f"""
        WITH w AS (
            SELECT driverId, count(*) AS wins
            FROM read_csv('{RES}', header = true) WHERE positionNumber = 1 GROUP BY driverId
        )
        SELECT d.id, coalesce(w.wins, 0), d.totalRaceWins
        FROM read_csv('{DRIVERS}', header = true) d LEFT JOIN w ON w.driverId = d.id
        WHERE coalesce(w.wins, 0) <> d.totalRaceWins
    """)

log("Records to check by hand against Wikipedia (external source):")
print(con.sql("""
    SELECT driverId, count(*) AS wins FROM winners
    WHERE driverId IN ('michael-schumacher', 'alain-prost', 'ayrton-senna')
    GROUP BY driverId ORDER BY wins DESC
"""))
print(con.sql("""
    SELECT year, grandPrixId, driverId, grid AS winning_from_grid
    FROM winners WHERE grandPrixId <> 'indianapolis' ORDER BY grid DESC NULLS LAST LIMIT 3
"""))

log(f"verification finished: {failures} failing check(s)")
sys.exit(1 if failures else 0)
