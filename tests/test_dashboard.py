import json
import pandas as pd
import pytest
from streamlit.testing.v1 import AppTest

from app.data_access import ROOT, read, period, select, level, volume_stats
from app.live import snapshot, sessions, windows


def test_reports():
    m = read("ml/model_manifest.json")
    assert m["dimension"] == 67
    assert m["test"]["all"] == read("ml/test_metrics.json")["all"]
    with pytest.raises(FileNotFoundError):
        read("application/absent.json")


def test_partitions():
    df = read("data/gold/predictions")
    assert not df.target_time.duplicated().any()
    assert (df.target_time-df.forecast_origin == pd.Timedelta(hours=1)).all()
    assert (df.split == "test").sum() == 5697


def test_filters():
    df = read("data/silver")
    day = pd.Timestamp("2012-10-02").date()
    part = period(df,"date_time",(day,day))
    d = select(part,[2012],[10],[1],(9,9),"Semaine",["Clouds"])
    assert len(d) == 1
    n,avg,med,mx = volume_stats(d)
    assert n==1 and avg==med==mx==d.traffic_volume.iloc[0]
    assert select(part,[],[],[],(0,23),"Week-end",[]).empty
    assert period(df,"date_time",(day,)).empty


def test_alert_bounds():
    q = read("congestion/congestion_thresholds.json")
    assert [level(v,q) for v in (0,q["p50"],q["p75"],q["p90"])] == ["LOW","MODERATE","HIGH","CRITICAL"]
    df = read("data/gold/predictions")
    assert df.prediction.map(lambda v:level(v,q)).equals(df.predicted_level)


def test_atomic_refresh(tmp_path):
    (tmp_path/"config.json").write_text('{"observations":2}')
    (tmp_path/"source.jsonl").write_text("future inaccessible")
    for folder in ("staging/000000000000","committed/000000000001.tmp","committed/000000000000"):
        d = tmp_path/folder
        d.mkdir(parents=True)
        (d/"metrics.json").write_text('{"batch_id":0,"predictions":0,"alerts":0}')
        (d/"accepted.jsonl").write_text('{"event_time":"2020-01-01 01:00:00"}')
    s = snapshot(tmp_path)
    assert len(s["accepted"]) == 1 and s["status"]=="Interrompue"
    d = tmp_path/"committed/000000000001"
    d.mkdir()
    assert len(snapshot(tmp_path)["accepted"]) == 1
    (d/"accepted.jsonl").write_text('{"event_time":"2020-01-01 02:00:00"}')
    (d/"metrics.json").write_text('{"batch_id":1,"predictions":0,"alerts":0}')
    assert len(snapshot(tmp_path)["accepted"]) == 2
    (tmp_path/"fixed").mkdir()
    (tmp_path/"fixed/part-invalid.parquet").write_text("invisible")
    assert windows(tmp_path/"fixed").empty


def test_live_reference():
    ref = read("streaming/streaming_summary.json")
    base = next(p for p in sessions() if p.name==ref["run"])
    s = snapshot(base)
    assert len(s["predictions"])==ref["predictions"]
    assert set(s["alerts"].alert_id)==set(s["predictions"].query("alert").alert_id)
    assert len(s["evaluations"])==45
    assert len(windows(base/"fixed"))==ref["fixed"]["windows"]


def test_navigation():
    page = AppTest.from_file(str(ROOT/"app/main.py"), default_timeout=30).run()
    assert not page.exception and len(page.sidebar.radio[0].options)==7
    page.button[0].click().run()
    assert page.sidebar.radio[0].value=="Traffic Analytics"
    for name in page.sidebar.radio[0].options:
        page.sidebar.radio[0].set_value(name).run()
        assert not page.exception and not page.error and not page.warning, name
        if name=="Live Command Center":
            page.button[0].click().run()
            assert not page.exception and page.metric
        if name=="AI Forecasting":
            page.radio(key="nav").set_value(name).run()
            assert len(page.get("plotly_chart"))>=6
