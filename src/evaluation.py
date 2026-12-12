"""Mesures matérialisées et export de petits résultats."""
import csv
import json
from pathlib import Path
from time import perf_counter

from pyspark.sql import functions as F
from src.ml_preprocessing import finite

ML = Path("results/ml")
RISK = Path("results/congestion")


def save(name, data, folder=ML):
    folder.mkdir(parents=True, exist_ok=True)
    (folder/(name+".json")).write_text(json.dumps(data, indent=2, default=str, allow_nan=False)+"\n")


def write_csv(path, rows):
    with path.open("w", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def metrics(df, total):
    y, p = F.col("label").cast("double"), F.col("prediction")
    e = p-y
    raw = F.col("raw_prediction") if "raw_prediction" in df.columns else p
    rows = (df.select(y.alias("y"), p.alias("p"), e.alias("e"), raw.alias("raw"),
                      F.explode(F.when(F.col("common"), F.array(F.lit("all"),F.lit("common")))
                                .otherwise(F.array(F.lit("all")))).alias("population"))
            .groupBy("population").agg(F.count("*").alias("n"),
                F.count_if(~finite(F.col("p")) | ~finite(F.col("raw"))).alias("bad"),
                F.avg(F.abs("e")).alias("mae"), F.sqrt(F.avg(F.col("e")**2)).alias("rmse"),
                F.var_pop("y").alias("variance"), F.median(F.abs("e")).alias("medae"),
                F.avg("e").alias("bias"), F.avg(F.abs("y")).alias("scale"),
                F.count_if(F.col("raw")<0).alias("clipped"),
                F.avg(F.abs(F.col("raw")-F.col("y"))).alias("raw_mae")).collect())
    out = {}
    for r in rows:
        if r.bad:
            raise ValueError("Prévision non finie")
        m = r.asDict()
        m.update(coverage=r.n/total, r2=1-r.rmse**2/r.variance if r.variance else None,
                 wape=r.mae/r.scale if r.scale else None)
        out[m.pop("population")] = m
    return out


def measure(df, total):
    start = perf_counter()
    scored = df.select("prediction","label","common",*(["raw_prediction"] if "raw_prediction" in df.columns else [])).cache()
    try:
        scored.agg(F.sum("prediction")).first()
        elapsed = perf_counter()-start
        return dict(seconds=elapsed, **metrics(scored, total))
    finally:
        scored.unpersist()


def baseline_scores(frame, total):
    scores = {}
    for name, flag in [("B1",None),("B2","daily_ok"),("B3","weekly_ok"),("B4",None)]:
        df = frame.withColumn("prediction", F.col(name))
        scores[name] = measure(df, total)
        if flag:
            scores[name]["native"] = metrics(df.filter(flag), total)["all"]
    return scores
