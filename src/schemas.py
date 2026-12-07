"""Explicit schemas for the raw F1DB CSV files (no inferSchema: types are part of the contract).

Only the columns the pipeline uses are typed precisely; the others are read as strings.
Column order must match the CSV header of the F1DB release.
"""

from pyspark.sql.types import (
    BooleanType,
    DateType,
    DecimalType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)


def _struct(cols):
    return StructType([StructField(name, typ, True) for name, typ in cols])


S, I, L, B = StringType(), IntegerType(), LongType(), BooleanType()

RESULTS = _struct([
    ("raceId", I), ("year", I), ("round", I), ("positionDisplayOrder", I),
    ("positionNumber", I), ("positionText", S), ("driverNumber", S), ("driverId", S),
    ("constructorId", S), ("engineManufacturerId", S), ("tyreManufacturerId", S),
    ("sharedCar", B), ("laps", I), ("time", S), ("timeMillis", L), ("timePenalty", S),
    ("timePenaltyMillis", L), ("gap", S), ("gapMillis", L), ("gapLaps", I),
    ("interval", S), ("intervalMillis", L), ("reasonRetired", S),
    ("points", DecimalType(8, 2)), ("polePosition", B),
    ("qualificationPositionNumber", I), ("qualificationPositionText", S),
    ("gridPositionNumber", I), ("gridPositionText", S), ("positionsGained", I),
    ("pitStops", I), ("fastestLap", S), ("driverOfTheDay", S), ("grandSlam", S),
])

_RACES_HEAD = [
    ("id", I), ("year", I), ("round", I), ("date", DateType()), ("time", S),
    ("grandPrixId", S), ("officialName", S), ("qualifyingFormat", S),
    ("sprintQualifyingFormat", S), ("circuitId", S), ("circuitLayoutId", S),
    ("circuitType", S), ("direction", S), ("courseLength", DecimalType(6, 3)),
    ("turns", I), ("laps", I), ("distance", DecimalType(8, 3)),
]
_RACES_TAIL = [
    "scheduledLaps", "scheduledDistance", "driversChampionshipDecider",
    "constructorsChampionshipDecider", "preQualifyingDate", "preQualifyingTime",
    "freePractice1Date", "freePractice1Time", "freePractice2Date", "freePractice2Time",
    "freePractice3Date", "freePractice3Time", "freePractice4Date", "freePractice4Time",
    "qualifying1Date", "qualifying1Time", "qualifying2Date", "qualifying2Time",
    "qualifyingDate", "qualifyingTime", "sprintQualifyingDate", "sprintQualifyingTime",
    "sprintRaceDate", "sprintRaceTime", "sprintRaceLaps", "sprintRaceDistance",
    "sprintRaceScheduledLaps", "sprintRaceScheduledDistance", "warmingUpDate",
    "warmingUpTime",
]
RACES = _struct(_RACES_HEAD + [(c, S) for c in _RACES_TAIL])

DRIVERS = _struct([
    ("id", S), ("name", S), ("firstName", S), ("lastName", S), ("fullName", S),
    ("abbreviation", S), ("permanentNumber", S), ("gender", S), ("dateOfBirth", S),
    ("dateOfDeath", S), ("placeOfBirth", S), ("countryOfBirthCountryId", S),
    ("nationalityCountryId", S), ("secondNationalityCountryId", S),
    ("bestChampionshipPosition", I), ("bestStartingGridPosition", I),
    ("bestRaceResult", I), ("bestSprintRaceResult", I), ("totalChampionshipWins", I),
    ("totalRaceEntries", I), ("totalRaceStarts", I), ("totalRaceWins", I),
    ("totalRaceLaps", I), ("totalPodiums", I), ("totalPoints", S),
    ("totalChampionshipPoints", S), ("totalPolePositions", I), ("totalFastestLaps", I),
    ("totalSprintRaceStarts", I), ("totalSprintRaceWins", I), ("totalDriverOfTheDay", I),
    ("totalGrandSlams", I),
])

SCHEMAS = {
    "results": RESULTS, "races": RACES, "drivers": DRIVERS,
}
