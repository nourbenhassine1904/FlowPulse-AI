import json
import os

import pandas as pd
import pytest

from app import data_access as data
from app.live import snapshot
from src.artifacts import fingerprint, thresholds, verified_manifest
from src.streaming.engine import bind_session


def test_train_limits():
    q = thresholds()
    assert [q[k] for k in ("p50","p75","p90")] == [3334,4928,5819]
    for value in (None, pd.NA, float("nan"), float("inf"), -1, "35", False):
        assert data.level(value,q) is None


def test_model_bytes(tmp_path):
    assert verified_manifest() == data.read("ml/model_manifest.json")
    part = tmp_path/"part"
    part.write_bytes(b"abc")
    manifest = tmp_path/"model_manifest.json"
    manifest.write_text(json.dumps(dict(model_sha256=fingerprint(tmp_path))))
    verified_manifest(tmp_path)
    part.write_bytes(b"abd")
    with pytest.raises(ValueError):
        verified_manifest(tmp_path)


def test_resume(tmp_path):
    (tmp_path/"committed").mkdir()
    config = dict(model_sha256="a")
    bind_session(tmp_path,config)
    bind_session(tmp_path,config)
    with pytest.raises(ValueError):
        bind_session(tmp_path,dict(model_sha256="b"))
    (tmp_path/"engine.json").write_text("{}")
    with pytest.raises(ValueError):
        bind_session(tmp_path,config)


def test_parquet_cache(tmp_path,monkeypatch):
    monkeypatch.setattr(data,"ROOT",tmp_path)
    folder = tmp_path/"data/sample"
    folder.mkdir(parents=True)
    part = folder/"part.parquet"
    pd.DataFrame(dict(x=[1])).to_parquet(part)
    stamp = folder.stat().st_mtime_ns
    assert data.read("data/sample").x.item() == 1
    pd.DataFrame(dict(x=[2])).to_parquet(part)
    os.utime(folder,ns=(stamp,stamp))
    assert data.read("data/sample").x.item() == 2


def test_restart_order_and_drain(tmp_path):
    (tmp_path/"config.json").write_text('{"observations":1}')
    folder = tmp_path/"progress"
    folder.mkdir()
    batch = tmp_path/"committed/000000000000"
    batch.mkdir(parents=True)
    (batch/"metrics.json").write_text('{"inputs":1,"batch_id":0,"predictions":1,"alerts":0,"evaluated":0}')
    (batch/"accepted.jsonl").write_text('{"event_time":"H"}')
    with pytest.raises(ValueError):
        snapshot(tmp_path)
    (batch/"predictions.jsonl").write_text('{"forecast_origin":"H"}')
    for i,run in enumerate(("f","a")):
        for name in ("fixed","sliding"):
            p = dict(name=name,batchId=i,timestamp=f"2026-01-01T00:00:0{i}.000Z",numInputRows=1-i,
                     triggerExecution=2,processedRowsPerSecond=1,eventTime={},stateOperators=[])
            (folder/f"{name}-{run}-{i:012}.json").write_text(json.dumps(p))
        s = snapshot(tmp_path)
        assert s["received"] and s["status"] == ("Terminée" if i else "Interrompue")
    assert s["progress"].batch.tolist() == [0,0,1,1]


def test_scientific_reference():
    scores = data.read("ml/test_metrics.json")["all"]
    base = data.read("ml/baseline_metrics.json")["test"]["B4"]["all"]
    params = verified_manifest()["config"]["params"]
    assert (params["numTrees"],params["maxDepth"]) == (36,10)
    assert (round(scores["mae"],2),round(scores["rmse"],2),round(scores["r2"],4)) == (149.92,230.07,.9865)
    assert round(scores["wape"]*100,2) == 4.46
    assert round(100*(1-scores["mae"]/base["mae"]),2) == 50.15
    risk = data.read("congestion/congestion_metrics.json")["test"]
    assert [round(100*risk[k],2) for k in ("accuracy","macro_f1","critical_recall")] == [90.45,87.23,84.27]
    for path,n in [("bronze",48204),("silver",40575),("gold/forecast",37986)]:
        import pyarrow.dataset as ds
        assert ds.dataset("data/"+path,format="parquet").count_rows() == n
