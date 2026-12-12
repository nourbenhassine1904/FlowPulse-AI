"""Contrôles unitaires et intégration sur le champion local après entraînement."""
import math
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from src.baselines import reconstruct, references
from src.congestion import annotate, classification, LEVELS
from src.evaluation import metrics
from src.inference import forecast, load, predict
from src.ml_preprocessing import ALLOW, prepare, validate
from src.session import session


@pytest.fixture(scope="module")
def spark():
    with session("FlowPulse-tests-ML") as active:
        yield active


@pytest.fixture(scope="module")
def champion():
    if not Path("models/forecast_champion/model_manifest.json").exists():
        pytest.skip("Requiert le champion local, lancer src.train_models")
    return load()


def test_whitelist():
    for family,n in [("A",22),("B",56)]:
        assert len(ALLOW[family]) == n
        for forbidden in ("label","target_time","future_weather","residual"):
            with pytest.raises(ValueError):
                validate(family,ALLOW[family]+[forbidden])


def test_metrics(spark):
    df = spark.createDataFrame([(0.,1.,False),(2.,4.,True)],"label double,prediction double,common boolean")
    m = metrics(df,2)
    assert m["all"]["mae"] == m["all"]["medae"] == m["all"]["bias"] == 1.5
    assert m["all"]["rmse"] == pytest.approx(math.sqrt(2.5))
    assert m["all"]["r2"] == pytest.approx(-1.5)
    assert m["all"]["wape"] == 1.5 and m["common"]["coverage"] == .5
    assert metrics(df.filter("label=0"),1)["all"]["wape"] is None


def test_baseline_residual(spark):
    frame = spark.createDataFrame([(10,20,30,1.),(5,None,None,-10.)],
                                  "lag_1h int,lag_24h int,lag_168h int,estimate double")
    a,b = reconstruct(references(frame),True).orderBy(F.desc("lag_1h")).collect()
    assert a.common and a.B4 == 24 and a.prediction == 25
    assert not b.common and b.B2 == b.B3 == b.B4 == 5 and b.prediction == 0


def test_limits_and_matrix(spark):
    rows = spark.createDataFrame([(1,0,0),(2,10,10),(3,20,20),(4,30,20),(5,30,30)],
                                 "i int,label int,prediction int")
    rows = rows.selectExpr("*","0 lag_1h","timestampadd(hour,i,timestamp_ntz'2020-01-01 00:00:00') target_time",
                           "timestamp_ntz'2020-01-01 00:00:00' forecast_origin")
    limits = dict(p50=10,p75=20,p90=30)
    out = annotate(rows,limits)
    items = out.orderBy("i").collect()
    assert [r.actual_level for r in items] == LEVELS+["CRITICAL"]
    assert [r.alert for r in items] == [False,False,True,True,True]
    assert items[-1].rising and items[-1].alert_id == annotate(rows,limits).filter("i=5").first().alert_id
    m = classification(out)
    assert m["matrix"][3] == [0,0,1,1] and m["critical_false_negatives"] == 1
    assert m["accuracy"] == .8 and m["critical_recall"] == .5


def test_unknown_and_imputation(spark,champion):
    model, manifest = champion
    assert "lag_1h_missing" in manifest["excluded"]
    assert manifest["reload_mismatch"] == 0
    df = spark.read.parquet("data/gold/forecast").filter("split='train'").limit(1).drop("label")
    vocab = model.stages[1].vocabulary
    frames = []
    for i,tokens in enumerate([[*vocab[:2],vocab[0],"inédit"],[],None]):
        frames.append(df.withColumns(dict(weather_main=F.lit(tokens).cast("array<string>"),
            temp_celsius=F.lit([float("nan"),float("inf"),None][i]).cast("double"),i=F.lit(i))))
    test = frames[0].union(frames[1]).union(frames[2])
    out = predict(test,model,manifest).orderBy("i").select("prediction","features","weather_vec").collect()
    assert [r.weather_vec.numNonzeros() for r in out] == [2,0,0]
    assert all(math.isfinite(r.prediction) and all(map(math.isfinite,r.features)) for r in out)


def test_bounded_gap_reload(spark,champion,tmp_path):
    model, manifest = champion
    gold = spark.read.parquet("data/gold/forecast").filter("split='train' and lag_2h is null")
    row = gold.orderBy("target_time").first()
    origin = row.forecast_origin
    expected = predict(gold.filter(F.col("forecast_origin")==origin).drop("label"),
                       model,manifest).select("prediction","features").first()
    from pyspark.ml import PipelineModel
    path = str(tmp_path/"model")
    model.save(path)
    history = spark.read.parquet("data/silver")
    actual = forecast(history,origin,PipelineModel.load(path),manifest).select("prediction","features").first()
    assert actual == expected


def test_gold_extra_columns():
    from types import SimpleNamespace
    from src.features import families
    from src.ml_preprocessing import CATALOG
    columns = list(CATALOG["types"])+["future_label","observed_weather_h1"]
    assert families(SimpleNamespace(columns=columns)) == CATALOG["families"]
