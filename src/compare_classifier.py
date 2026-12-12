"""Comparateur indépendant sur validation uniquement, sans changement des alertes."""
import json
from time import perf_counter
from pyspark.ml import PipelineModel
from pyspark.ml.classification import RandomForestClassifier
from pyspark.sql import functions as F

from src.congestion import LEVELS, classification, level
from src.evaluation import RISK, save
from src.inference import load
from src.ml_preprocessing import prepare
from src.session import session


def run(spark):
    champion, manifest = load()
    q = json.loads((RISK/"congestion_thresholds.json").read_text())
    pipe = PipelineModel(champion.stages[:-1])
    gold = spark.read.parquet("data/gold/forecast")
    names = F.array(*map(F.lit, LEVELS))

    def inputs(split):
        frame = prepare(gold.filter(F.col("split")==split),manifest["config"]["family"])[0]
        return pipe.transform(frame).select("features",level("label",q).alias("class_id"))

    params = dict(numTrees=24,maxDepth=8,minInstancesPerNode=8,seed=manifest["seed"])
    start = perf_counter()
    forest = RandomForestClassifier(labelCol="class_id",**params).fit(inputs("train"))
    elapsed = perf_counter()-start
    pred = forest.transform(inputs("validation")).select(names[F.col("class_id")].alias("actual_level"),
        names[F.col("prediction").cast("int")].alias("predicted_level"))
    save("classifier_validation",dict(params=params,fit_seconds=elapsed,**classification(pred)),RISK)


if __name__ == "__main__":
    with session("FlowPulse-RF-classes") as spark:
        run(spark)
