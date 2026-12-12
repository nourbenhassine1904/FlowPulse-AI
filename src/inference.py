"""Prévision sans label, à partir de Gold ou d'un historique Silver."""
import json
from pathlib import Path
from pyspark.ml import PipelineModel
from pyspark.sql import functions as F

from src.baselines import references, reconstruct
from src.features import build_features
from src.ml_preprocessing import prepare, validate


def load(path="models/forecast_champion"):
    return PipelineModel.load(path), json.loads((Path(path)/"model_manifest.json").read_text())


def predict(df, model, manifest):
    family = manifest["config"]["family"]
    validate(family,manifest["allowlist"])
    ready = prepare(references(df),family)[0]
    return reconstruct(model.transform(ready),manifest["config"]["residual"])


def forecast(history, origin, model, manifest):
    h = F.lit(origin).cast("timestamp_ntz")
    bounded = history.filter(F.col("date_time").between(h-F.expr("interval 167 hours"),h))
    return predict(build_features(bounded).filter(F.col("forecast_origin")==h),model,manifest)
