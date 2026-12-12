"""Exécution depuis la racine du dépôt."""
from datetime import timedelta
from zoneinfo import ZoneInfo
import csv
import json
import logging
from pathlib import Path

from pyspark.sql import functions as F

from scripts.download import download
from src.session import session
from src.traffic import CATEGORIES, LIMITS, gaps, hourly, ingest, invalid, parse, silver

OUT = Path("results/data_quality")


def clock_changes(groups, start, end):
    """Diagnostic sous l'hypothèse d'une horloge civile du Minnesota."""
    zone = ZoneInfo("America/Chicago")
    candidates = {}
    while start <= end:
        early = start.replace(tzinfo=zone, fold=0).utcoffset()
        late = start.replace(tzinfo=zone, fold=1).utcoffset()
        if early != late:
            candidates[start] = "ambiguous" if early > late else "nonexistent"
        start += timedelta(hours=1)
    counts = {r.hour: r.records for r in groups.filter(
        F.col("hour").cast("string").isin([str(t) for t in candidates])
    ).select("hour", "records").collect()}
    return [{"hour": t, "type": kind, "records": counts.get(t, 0)}
            for t, kind in candidates.items()]




def save(name, obj):
    (OUT / (name + ".json")).write_text(
        json.dumps(obj, indent=2, default=str, sort_keys=True) + "\n")


def profile(df, clean=False):
    numeric = ["temp_c" if clean and c == "temp" else c for c in LIMITS]
    distributions = {}
    for c in CATEGORIES:
        values = df.select(F.explode(c).alias(c)) if clean else df.select(c)
        counts = {r[0]: r[1] for r in values.groupBy(c).count().collect()}
        distributions[c] = dict(cardinality=len(counts), counts=counts)
    return dict(rows=df.count(), columns=len(df.columns), schema=df.schema.jsonValue(),
                nulls=df.agg(*[F.count_if(F.col(c).isNull()).alias(c)
                               for c in df.columns]).first().asDict(),
                statistics=[r.asDict() for r in df.select(numeric).summary().collect()],
                categories=distributions)


def run(spark):
    OUT.mkdir(parents=True, exist_ok=True)
    logging.info("Validation UCI et ingestion Bronze")
    ingest(spark, download()).write.mode("overwrite").parquet("data/bronze")
    raw = spark.read.parquet("data/bronze").cache()
    parsed = parse(raw)
    report = profile(raw)
    report["blank"] = raw.agg(*[F.count_if(F.trim(c) == "").alias(c)
                                for c in CATEGORIES + ["date_time"]]).first().asDict()
    report["invalid_time"] = parsed.filter(
        "hour is null or hour != date_trunc('hour',hour)").count()
    save("raw_profile", report)
    if report["rows"] != 48204 or report["invalid_time"] or any(report["nulls"].values()) or any(report["blank"].values()):
        raise ValueError("Source inattendue, examiner raw_profile.json")
    logging.info("Audit horaire")
    groups = hourly(parsed).cache()
    summary = groups.selectExpr(
        "min(hour) as start", "max(hour) as end", "count(*) as hours",
        "sum(records-unique_records) as exact_duplicates",
        "count_if(records>1) as repeated_hours", "sum(records-1) as excess_rows",
        "count_if(weather_count>1) as multiple_weather",
        "count_if(size(volumes)!=1) as conflicts").first().asDict()
    missing = gaps(groups).collect()
    with (OUT / "missing_hours.csv").open("w", newline="") as file:
        writer = csv.writer(file, lineterminator="\n")
        writer.writerow(["date_time"])
        writer.writerows(missing)
    summary.update(missing_hours=len(missing), raw_rows=report["rows"])
    anomalies = {}
    anomalies["civil_time_check"] = clock_changes(groups, summary["start"], summary["end"])
    for c, limits in LIMITS.items():
        rows = raw.filter(invalid(c)).select("date_time", c).orderBy("date_time", c).collect()
        anomalies[c] = dict(valid_range=limits, count=len(rows), observations=list(rows))
    anomalies["conflicts"] = groups.filter("size(volumes)!=1").select("hour", "volumes").collect()
    save("anomaly_summary", anomalies)
    if summary["conflicts"] or anomalies["traffic_volume"]["count"]:
        raise ValueError("Volumes à examiner avant consolidation")
    logging.info("Écriture Silver")
    silver(groups).write.mode("overwrite").parquet("data/silver")
    clean = spark.read.parquet("data/silver")
    result = profile(clean, True)
    summary["silver_rows"] = result["rows"]
    if result["rows"] != summary["hours"]:
        raise ValueError("Perte d'heures")
    save("clean_profile", result)
    save("cleaning_summary", summary)
    groups.unpersist()
    raw.unpersist()
    return summary


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    with session() as spark:
        print(run(spark))
