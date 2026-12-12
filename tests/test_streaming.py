"""Exécutions Spark réelles sur des sessions isolées, sans effacer les preuves."""
import json
from datetime import datetime
from pathlib import Path
import uuid
import pytest

from src.inference import load
from src.session import session
from src.streaming.demo import scenario
from src.streaming.engine import launch, progress
from src.streaming.monitoring import inspect, table
from src.streaming.replay import root, event_id, lines, replay, init
from src.streaming.state import Commit, EVENT, valid, evaluate

Q = json.loads(Path("results/congestion/congestion_thresholds.json").read_text())


@pytest.fixture(scope="module")
def spark():
    with session("FlowPulse-tests-stream") as s:
        yield s


@pytest.fixture(scope="module")
def proof(spark):
    run = "test_"+uuid.uuid4().hex
    scenario(spark,run)
    base = root(run)
    return base,inspect(spark,run,base/"reports")


def test_contract():
    t = "2018-03-09 12:00:00"
    r = dict(event_time=t,event_id=event_id(t),sensor_id="ATR301",road_direction="W",
             ingestion_time="2026-12-12T10:00:00+00:00",traffic_volume=0,temp_celsius=None,
             clouds_all=10.,snow_1h=0.,rain_1h=None,weather_main=["Clear"])
    assert set(EVENT.names)==set(r)|{"_corrupt"} and valid(r)
    for k,x in [("traffic_volume",-1),("traffic_volume",None),("traffic_volume","42"),
                ("event_time","bad"),("event_id","other"),("temp_celsius",float("nan"))]:
        assert not valid({**r,k:x})
    assert evaluate({"target_time":"09:00"},{"forecast_origin":"10:00"}) is None


def test_warmup_and_causality(proof):
    base,(_,parity,_,_) = proof
    source = lines(base/"source.jsonl")
    warm = lines(base/"warm.jsonl")
    assert len(warm)==167 and max(r["event_time"] for r in warm)<source[0]["event_time"]
    assert not set(source[0]) & {"label","prediction","target_time"}
    assert source==sorted(source,key=lambda r:r["event_time"])
    assert replay(base.name,0)==0
    assert parity["compared"]==46 and parity["max_absolute_difference"]<=1e-7
    assert parity["wrong_level"]==parity["wrong_alert"]==0
    for p in (base/"committed").glob("*/state.json"):
        state = json.loads(p.read_text())
        assert len(state["history"])<=168
        assert state["history"][-1]["event_time"]==state["last"]["forecast_origin"]


def test_atomic_recovery_and_duplicates(proof):
    base,(counts,_,r,_) = proof
    assert not r["spark_commit_before"] and r["spark_commit_after"] and r["unchanged"]
    assert len(r["query_ids"])==1 and len(r["spark_runs"])==3
    assert counts["inputs"]==counts["published_rows"]==53 and counts["predictions"]==48
    assert counts["duplicate"]==2 and counts["invalid"]==2 and counts["late"]==1
    assert r["duplicate_predictions"]==r["duplicate_alerts"]==r["duplicate_observations"]==0
    assert len(table(base,"quarantine"))==5


def test_delayed_targets_and_alerts(proof):
    base,(_,_,_,ev) = proof
    alerts = table(base,"alerts")
    assert len(alerts)==9 and all(r["predicted_volume"]>=4928 and r["alert_id"] for r in alerts)
    assert ev["evaluated"]==45 and ev["unmatched"]==3
    targets = {r["target_time"] for r in table(base,"evaluations")}
    assert not targets & {"2018-03-10 02:00:00","2018-03-11 02:00:00","2018-03-11 14:00:00"}
    assert len(lines(base/"committed/000000000000/evaluations.jsonl"))==11


def test_windows_and_watermark(proof,spark):
    base,(report,_,_,_) = proof
    assert report["probe"]["dropped"]==6
    for name,n in [("fixed",15),("sliding",47)]:
        assert report[name]["watermark"]=="2018-03-11T11:00:00.000Z"
        assert report[name]["windows"]==report[name]["unique_windows"]==n
        windows = spark.read.parquet(str(base/name)).selectExpr(
            "cast(start as string) a","cast(end as string) b","observations","mean_volume","max_volume","high_count")
        obs = table(base,"accepted")
        for r in windows.collect():
            v = [x["traffic_volume"] for x in obs if r.a<=x["event_time"]<r.b]
            assert r.observations==len(v) and r.max_volume==max(v)
            assert r.mean_volume==pytest.approx(sum(v)/len(v)) and r.high_count==sum(x>=4928 for x in v)


def test_live_publication(spark):
    name = "live_"+uuid.uuid4().hex
    init(spark,name,limit=2,size=1)
    base = root(name)
    q = launch(spark,base,"forecast",False,1,"2 hours","2 seconds",Commit(base,load(),Q))
    try:
        for expected in (1,2):
            assert replay(name,0,1)==1
            q.processAllAvailable()
            assert len(table(base,"predictions"))==expected
            assert len(table(base,"evaluations"))==expected-1
    finally:
        q.stop()
        progress(q,base)
    assert sum(json.loads(f.read_text())["numInputRows"] for f in (base/"progress").glob("*.json"))==2


def test_idle_poll_does_not_hide_real_batch(tmp_path):
    from types import SimpleNamespace
    (tmp_path/"progress").mkdir()
    idle = dict(batchId=0,runId="id",durationMs={"triggerExecution":12},numInputRows=0)
    active = dict(idle,durationMs={"addBatch":100,"triggerExecution":130},numInputRows=12)
    progress(SimpleNamespace(name="forecast",recentProgress=[idle,active]),tmp_path)
    entries = list((tmp_path/"progress").glob("*.json"))
    assert len(entries)==1 and json.loads(entries[0].read_text())["numInputRows"]==12


def test_graceful_stop(tmp_path):
    from src.streaming.engine import wait

    class Active:
        isActive = True
        recentProgress = []

        def exception(self):
            return None

        def stop(self):
            self.isActive = False

        def awaitTermination(self):
            raise AssertionError("Attente bloquante pendant un arrêt explicite")

    q = Active()
    (tmp_path/"stop.request").touch()
    wait([q],tmp_path,1)
    assert not q.isActive
