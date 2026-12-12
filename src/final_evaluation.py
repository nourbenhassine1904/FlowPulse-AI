"""Évaluation du modèle verrouillé. Aucun ajustement dans ce module."""
import json
from pathlib import Path
from time import perf_counter

from pyspark.sql import functions as F
from src.baselines import references
from src.congestion import annotate, classification, LEVELS
from src.evaluation import ML, RISK, baseline_scores, metrics, save, write_csv
from src.inference import load, predict
from src.session import session

PREDICTIONS = "data/gold/predictions"


def error_analysis(df):
    report = {}
    for key in ("hour","day_of_week","is_weekend","weekday_peak","actual_level"):
        rows = df.groupBy(key).agg(F.count("*").alias("n"),F.avg("absolute_error").alias("mae"),
            F.avg("error").alias("bias"),F.sqrt(F.avg(F.col("error")**2)).alias("rmse")).orderBy(key)
        report[key] = [r.asDict() for r in rows.collect()]
    report["extremes"] = [r.asDict() for r in df.select("target_time","label","prediction","error")
                         .orderBy(F.desc(F.abs("error")),"target_time").take(15)]
    report["residuals"] = [r.asDict() for r in df.groupBy(
        (F.floor(F.col("error")/100)*100).alias("bin")).count().orderBy("bin").collect()]
    report["alerts"] = df.selectExpr("count_if(alert) total","count_if(alert and rising) rising",
        "count(distinct alert_id) ids").first().asDict()
    return report


def run(spark):
    model, manifest = load()
    q = json.loads((RISK/"congestion_thresholds.json").read_text())
    base = json.loads((ML/"baseline_metrics.json").read_text())
    risk = {}
    for split in ("validation","test"):
        df = spark.read.parquet("data/gold/forecast").filter(F.col("split")==split).cache()
        n = df.count()
        if n != manifest["splits"]["splits"][split]["rows"]:
            raise ValueError(split)
        start = perf_counter()
        scored = predict(df,model,manifest).select("forecast_origin","target_time","split",
            "hour","day_of_week","is_weekend",F.col("x_weekday_peak").alias("weekday_peak"),
            "lag_1h","label","common","B1","B2","B3","B4","raw_prediction","prediction").cache()
        try:
            scored.agg(F.sum("prediction")).first()
            elapsed = perf_counter()-start
            result = metrics(scored,n)
            result["pipeline_seconds"] = elapsed
            if split=="validation":
                if abs(result["all"]["mae"]-manifest["validation"]["all"]["mae"])>1e-7:
                    raise ValueError("MAE différente après rechargement")
            else:
                base[split] = baseline_scores(references(df),n)
                save("test_metrics",result)
                manifest["test"] = result
            labelled = annotate(scored,q).withColumn("error",F.col("prediction")-F.col("label"))
            labelled = labelled.withColumn("absolute_error",F.abs("error"))
            path = PREDICTIONS+"/split="+split
            labelled.drop("split").write.mode("overwrite").parquet(path)
            stored = spark.read.parquet(path)
            risk[split] = classification(stored)
            if split=="test":
                save("error_analysis",error_analysis(stored))
        finally:
            scored.unpersist()
            df.unpersist()
    save("baseline_metrics",base)
    save("model_manifest",manifest)
    save("model_manifest",manifest,Path("models/forecast_champion"))
    save("congestion_metrics",risk,RISK)
    write_csv(RISK/"confusion_matrix.csv",[
        dict(actual=k,**dict(zip(LEVELS,row))) for k,row in zip(LEVELS,risk["test"]["matrix"])])
    print("Évaluation terminée",manifest["champion"],manifest["test"]["all"])


if __name__ == "__main__":
    with session("FlowPulse-évaluation") as spark:
        run(spark)
