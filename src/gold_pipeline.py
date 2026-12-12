"""Construction de Gold à partir des Parquet existants."""
import json
import logging
from pathlib import Path
from pyspark.sql import functions as F

from src.features import build_features, families, with_labels
from src.session import session
from src.split import assign, boundaries

ROOT = Path("data/gold")
REPORT = Path("results/features")


def save(name, obj):
    REPORT.mkdir(parents=True, exist_ok=True)
    (REPORT / (name+".json")).write_text(json.dumps(obj, indent=2, default=str)+"\n")


def verify(spark, silver):
    raw = spark.read.parquet("data/bronze")
    pairs = raw.selectExpr("cast(date_time as timestamp_ntz) date_time", "traffic_volume").distinct()
    cols = ["date_time", "traffic_volume"]
    stats = silver.selectExpr("count(*)", "count(distinct date_time)", "sum(records-unique_records)",
                              "count_if(records>1)", "count_if(weather_count>1)",
                              "count_if(temp_c is null)", "count_if(rain_1h is null)",
                              "count_if(weather_main != array_sort(weather_main))",
                              "timestampdiff(hour,min(date_time),max(date_time))+1").first()
    if (tuple(stats) != (40575,40575,17,5445,5430,10,1,0,52551)
            or silver.schema["date_time"].dataType.simpleString() != "timestamp_ntz"
            or raw.count() != 48204 or pairs.count() != 40575
            or pairs.exceptAll(silver.select(*cols)).count()):
        raise ValueError(f"Divergence avec la phase 1 : {stats}")


def export(spark, silver, limits):
    frame = assign(with_labels(build_features(silver), silver), limits)
    path = str(ROOT / "forecast")
    frame.write.mode("overwrite").partitionBy("split").parquet(path)
    gold = spark.read.parquet(path).cache()
    try:
        config = families(gold)
        features = config["enhanced_temporal"]
        save("feature_catalog", dict(types=dict(gold.dtypes), families=config,
                                     baselines=dict(persistence="lag_1h", daily="lag_24h",
                                                    weekly="lag_168h")))
        rows = gold.groupBy("split").agg(
            F.min("target_time").alias("start"), F.max("target_time").alias("end"),
            F.count("*").alias("n"), F.countDistinct("target_time").alias("unique"),
            F.count_if(F.expr("target_time != forecast_origin + interval 1 hour")).alias("errors"),
            F.count_if(F.expr("lag_24h is not null and lag_168h is not null")).alias("common"),
            *[F.count(c).alias(c) for c in features]).orderBy("start").collect()
        splits, availability, baselines = {}, {}, {}
        for r in rows:
            if r.errors or r.n != r.unique:
                raise ValueError("Horizon ou unicité invalide")
            splits[r.split] = dict(start=r.start, end=r.end, rows=r.n)
            availability[r.split] = {c: dict(available=r[c], fraction=r[c]/r.n) for c in features}
            baselines[r.split] = {c: dict(n=r[c], fraction=r[c]/r.n)
                                  for c in ["lag_1h", "lag_24h", "lag_168h", "common"]}
        n = sum(r.n for r in rows)
        save("split_summary", dict(limits=limits, splits=splits))
        save("feature_availability", availability)
        save("baseline_coverage", baselines)
        origins = silver.count()
        save("feature_profile", dict(rows=n, features=len(features), origins=origins,
                                     missing_internal=origins-n-1, beyond_end=1,
                                     available={c: sum(r[c] for r in rows) for c in features}))
        metadata = ROOT / "metadata"
        metadata.mkdir(exist_ok=True)
        for report in REPORT.glob("*.json"):
            (metadata/report.name).write_bytes(report.read_bytes())
        logging.info("Découpage %s", splits)
    finally:
        gold.unpersist()


def run(spark, mode="all"):
    silver = spark.read.parquet("data/silver").cache()
    try:
        verify(spark, silver)
        limits = boundaries(silver)
        logging.info("Frontières %s", limits)
        if mode != "eda":
            export(spark, silver, limits)
        if mode != "features":
            from src.analytics import analyze
            analyze(spark, silver, limits["train_end"])
    finally:
        silver.unpersist()


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["all", "eda", "features"], default="all")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    with session("FlowPulse-Gold") as spark:
        run(spark, args.mode)
