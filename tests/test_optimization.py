"""Qualité des comparaisons et garde-fous des expériences locales."""
import csv
import json
from pathlib import Path

import pytest
from pyspark.sql import functions as F
from src.optimization import OUT
from src.optimization.benchmarks import retained, SHUFFLE, AQE
from src.optimization.observability import settings, storage, sanitize
from src.optimization.report import summary, speedup, csvfile
from src.optimization.streaming import fresh
from src.optimization.workloads import SIZES, replicate, join, aggregate
from src.session import session
from src.streaming.replay import root


@pytest.fixture(scope="module")
def spark():
    with session("FlowPulse-tests-perf") as active:
        yield active


def test_statistics():
    assert speedup(10,5)==2 and speedup(5,10)==.5
    s = summary([3,1,2])
    assert (s["median_ms"],s["min_ms"],s["max_ms"])==(2,1,3)
    for invalid in [0,-1,float("nan"),float("inf")]:
        with pytest.raises(ValueError):
            speedup(invalid,1)
        with pytest.raises(ValueError):
            speedup(1,invalid)


def test_synthetic(spark):
    base = spark.read.parquet("data/silver")
    for n in SIZES:
        result = replicate(base,n).agg(F.count("*"),F.max("sensor_id")).first()
        assert tuple(result)==(40575*n,n-1)
    with pytest.raises(ValueError):
        replicate(base,101)


def test_equivalent_and_restored(spark):
    base = spark.read.parquet("data/silver")
    old = [spark.conf.get(k) for k in [SHUFFLE,AQE]]
    expected = sorted(aggregate(base).collect())
    with pytest.raises(RuntimeError):
        with settings(spark,**{SHUFFLE:4,AQE:False}):
            assert sorted(aggregate(base).collect())==expected
            assert sorted(join(base).collect())==sorted(join(base,True).collect())
            raise RuntimeError("Fin simulée")
    assert old==[spark.conf.get(k) for k in [SHUFFLE,AQE]]


def test_cache_release(spark):
    for mode in ("cache","persist"):
        with retained(spark.range(10000),mode) as df:
            assert df.agg(F.sum("id")).first()[0]==49995000
            assert storage(spark.sparkContext)["cached_partitions"]>0
        assert storage(spark.sparkContext)["cached_partitions"]==0


def test_isolation():
    a,b = fresh(),fresh()
    assert root(a)!=root(b)
    for name in [a,b]:
        assert not root(name).exists() and not (Path("checkpoints")/name).exists()


def test_export(tmp_path):
    csvfile(tmp_path/"out.csv",[dict(key="a",ms=2),dict(key="b",ms=5,task=4)])
    with (tmp_path/"out.csv").open() as f:
        assert list(csv.DictReader(f))[1]["task"]=="4"
    assert sanitize("file:/home/private/project/data, 192.0.2.1")=="<source>, <adresse>"


def test_scientific_outputs(spark):
    def read(path):
        return json.loads(Path(path).read_text())
    assert spark.read.parquet("data/bronze").count()==48204
    assert spark.read.parquet("data/silver").count()==40575
    assert spark.read.parquet("data/gold/forecast").count()==37986
    m = read("results/ml/model_manifest.json")
    assert m==read("models/forecast_champion/model_manifest.json")
    assert (m["dimension"],m["config"]["params"]["numTrees"],m["config"]["params"]["maxDepth"])==(67,36,10)
    assert round(m["test"]["all"]["mae"],2)==149.92
    assert read("results/streaming/parity_report.json")["max_absolute_difference"]==0
    assert read("results/streaming/streaming_summary.json")["predictions"]==48


def test_campaign_contract():
    from src.optimization.report import comparisons
    from statistics import median, pstdev

    def report(name):
        return json.loads((OUT / (name + ".json")).read_text())

    with (OUT / "benchmark_results.csv").open() as f:
        rows = list(csv.DictReader(f))
    stats = report("benchmark_summary")["measurements"]
    metrics = report("spark_metrics")["groups"]
    cases = {r["case"] for r in rows}
    assert len(cases) == 56 and len(rows) == len({r["id"] for r in rows}) == 224
    signatures = {}
    for case in cases:
        sample = [r for r in rows if r["case"] == case]
        assert sorted(r["iteration"] for r in sample) == list("0123")
        expected = summary([float(r["ms"]) for r in sample if r["iteration"] != "0"])
        assert expected.items() <= stats[case].items()
        for r in sample:
            assert r["status"] == "ok" and (OUT / r["plan"]).stat().st_size
            assert int(r["tasks"]) == metrics[r["id"]]["tasks"] > 0
            if case.startswith("write_"):
                continue
            factor = int(case.split("_")[-1]) if case.startswith("scale_") else 1
            assert int(r["rows"]) == factor * 40575
            n, volume = (10377, 59217632) if "filter" in case else (40575, 133518143)
            assert (int(r["matched"]), int(r["volume"])) == (factor*n, factor*volume)
            if case.startswith("layout_"):
                continue
            key = case
            if case.startswith(("join_", "aqe_join_", "merge", "broadcast")):
                key = "join"
            elif case.startswith(("agg_", "aqe_agg_", "hourly_")):
                key = "agg"
            elif case.startswith("cache_") or case.endswith(("_csv", "_parquet")):
                key = case.split("_")[0]
            assert r["result"] and signatures.setdefault(key, r["result"]) == r["result"]
    assert report("optimization_recommendations") == comparisons(stats)
    assert report("storage_comparison")["exact_round_trip"]
    with (OUT / "scalability_results.csv").open() as f:
        assert {r["case"]: float(r["median_ms"]) for r in csv.DictReader(f)} == {
            k: v["median_ms"] for k,v in stats.items() if k.startswith("scale_")}
    stream = report("streaming_benchmark")
    assert stream["identical"] and len(stream["runs"]) == 9
    assert [s["size"] for s in stream["summary"]] == [4,12,24]
    for s in stream["summary"]:
        group = [r for r in stream["runs"] if r["size"] == s["size"]]
        assert sorted(r["round"] for r in group) == [1,2,3]
        for r in group:
            assert (r["status"], r["predictions"], r["alerts"]) == ("ok",48,9)
            assert r["batches"] * s["size"] == 48
        for key, values in s.items():
            if isinstance(values, dict):
                a = [median(r[key]) if isinstance(r[key],list) else r[key] for r in group]
                assert values == dict(median=median(a), min=min(a), max=max(a), sd=pstdev(a))
