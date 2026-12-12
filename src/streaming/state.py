"""Contrat JSON, état borné et transaction locale d'un lot."""
from datetime import datetime, timedelta
from pathlib import Path
import json
import math
from time import perf_counter
import uuid

from pyspark.sql import types as T, functions as F

from src.features import build_features
from src.inference import predict, forecast
from src.congestion import annotate
from .replay import FMT, event_id, lines, now, records, write

EVENT = T.StructType([T.StructField(k,T.StringType()) for k in
    ("event_id","sensor_id","road_direction","event_time","ingestion_time")]+[
    T.StructField("traffic_volume",T.IntegerType()),
    *[T.StructField(k,T.DoubleType()) for k in ("temp_celsius","rain_1h","snow_1h","clouds_all")],
    T.StructField("weather_main",T.ArrayType(T.StringType())),T.StructField("_corrupt",T.StringType())])
HISTORY = """date_time timestamp_ntz, traffic_volume int, temp_c double, rain_1h double,
snow_1h double, clouds_all double, weather_main array<string>"""
BOUNDS = dict(temp_celsius=(-73.15,56.85),rain_1h=(0,300),snow_1h=(0,100),clouds_all=(0,100))


def valid(r):
    try:
        t = datetime.strptime(r["event_time"],FMT)
        ing = datetime.fromisoformat(r["ingestion_time"])
        return (not r.get("_corrupt") and t.strftime(FMT)==r["event_time"] and not (t.minute or t.second)
                and ing.utcoffset()==timedelta(0) and r["sensor_id"]=="ATR301" and r["road_direction"]=="W"
                and r["event_id"]==event_id(r["event_time"])
                and type(r["traffic_volume"]) is int and 0<=r["traffic_volume"]<=10000
                and all(r[c] is None or lo<=r[c]<=hi for c,(lo,hi) in BOUNDS.items())
                and isinstance(r["weather_main"],list)
                and all(isinstance(w,str) and w.strip() for w in r["weather_main"]))
    except (ValueError,KeyError,TypeError):
        return False


def dt(row):
    return datetime.fromisoformat(row["event_time"])


def bounded(rows, origin):
    return [r for r in rows if origin-timedelta(hours=167)<=dt(r)<=origin]


def history_frame(spark, rows):
    return spark.createDataFrame([(dt(r),r["traffic_volume"],*[r[c] for c in BOUNDS],
                                   r["weather_main"]) for r in rows], HISTORY)


def infer(spark, old, new, bundle, q):
    history = history_frame(spark,bounded(old,dt(new[0]))+new)
    if len(new)==1:
        pred = forecast(history,new[0]["event_time"],*bundle)
    else:
        features = build_features(history).filter(F.col("forecast_origin")>=F.lit(dt(new[0])))
        pred = predict(features,*bundle)
    rows = annotate(pred,q).selectExpr(
        "forecast_origin","target_time","lag_1h observed_volume_at_origin","prediction predicted_volume",
        "current_level observed_risk","predicted_level predicted_risk","rising risk_increase",
        "alert","alert_id","alert_time","explanation","recommendation").collect()
    result = []
    for row in sorted(rows,key=lambda x:x.forecast_origin):
        r = {k:str(v) if isinstance(v,datetime) else v for k,v in row.asDict().items()}
        if not math.isfinite(r["predicted_volume"]):
            raise ValueError("Prévision non finie")
        r.update(forecast_id="ATR301-W-H1-"+r["target_time"],model_version=bundle[1]["version"])
        result.append(r)
    if [r["forecast_origin"] for r in result] != [r["event_time"] for r in new]:
        raise ValueError("Origines incohérentes")
    return result


def evaluate(previous, current):
    if not previous or previous["target_time"]!=current["forecast_origin"]:
        return None
    y = current["observed_volume_at_origin"]
    error = previous["predicted_volume"]-y
    high = current["observed_risk"] in ("HIGH","CRITICAL")
    outcome = ("TP" if high else "FP") if previous["alert"] else ("FN" if high else "TN")
    return dict(forecast_id=previous["forecast_id"],target_time=previous["target_time"],
                label=y,prediction=previous["predicted_volume"],error=error,absolute_error=abs(error),
                squared_error=error**2,actual_level=current["observed_risk"],
                predicted_level=previous["predicted_risk"],alert_result=outcome)


def decode(rows, state, cfg):
    accepted, rejected = [], []
    seen = {r["event_time"] for r in state["history"]}
    for row in sorted(rows,key=lambda x:(x.event_time or "",x.ingestion_time or "",x.raw)):
        r = row.asDict()
        raw = r.pop("raw")
        stamp = r["event_time"]
        reason = None
        if not valid(r) or stamp>cfg["end"]:
            reason = "invalid"
        elif stamp<cfg["start"]:
            reason = "late"
        elif stamp in seen:
            reason = "duplicate"
        elif state["last"] and stamp<=state["last"]["forecast_origin"]:
            reason = "late"
        if reason:
            rejected.append(dict(reason=reason,raw=raw))
        else:
            r.pop("_corrupt")
            accepted.append(r)
            seen.add(stamp)
    return accepted,rejected


class Commit:
    def __init__(self, base, bundle, q, fail_after=None):
        self.base,self.bundle,self.q,self.fail_after = base,bundle,q,fail_after
        self.cfg = json.loads((base/"config.json").read_text())

    def __call__(self, df, batch_id):
        start = perf_counter()
        processing = now()
        dest = self.base/"committed"/f"{batch_id:012}"
        if dest.exists():
            print("Lot déjà publié",batch_id,flush=True)
            return
        if batch_id:
            prev = dest.parent/f"{batch_id-1:012}"/"state.json"
            state = json.loads(prev.read_text())
        else:
            state = dict(history=lines(self.base/"warm.jsonl"),last=None,n=0,sae=0.,sse=0.)
        rows = df.take(4097)
        if len(rows)>4096:
            raise ValueError("Réduire le nombre de fichiers par micro-lot")
        new,bad = decode(rows,state,self.cfg)
        tick = perf_counter()
        predictions = infer(df.sparkSession,state["history"],new,self.bundle,self.q) if new else []
        infer_ms = 1000*(perf_counter()-tick)
        evaluations = []
        for r in predictions:
            r.update(batch_id=batch_id,processing_time=processing,run_id=self.cfg["run"],
                     sensor_id="ATR301",road_direction="W")
            evaluation = evaluate(state["last"],r)
            if evaluation:
                evaluations.append(evaluation)
                state["n"] += 1
                state["sae"] += evaluation["absolute_error"]
                state["sse"] += evaluation["squared_error"]
            state["last"] = r
        if new:
            state["history"] = bounded(state["history"]+new,dt(new[-1]))
        alerts = [r for r in predictions if r["alert"]]
        tmp = self.base/"staging"/uuid.uuid4().hex
        tmp.mkdir()
        for key,data in dict(accepted=new,predictions=predictions,alerts=alerts,
                             evaluations=evaluations,quarantine=bad).items():
            if data:
                records(tmp/(key+".jsonl"),data)
        write(tmp/"state.json",state)
        waits = [(datetime.fromisoformat(processing)-datetime.fromisoformat(r["ingestion_time"])).total_seconds()
                 for r in new]
        info = dict(batch_id=batch_id,inputs=len(rows),predictions=len(new),alerts=len(alerts),
                    evaluated=len(evaluations),evaluated_total=state["n"],
                    mae=state["sae"]/state["n"] if state["n"] else None,
                    rmse=math.sqrt(state["sse"]/state["n"]) if state["n"] else None,
                    ingestion_wait_s=sum(waits)/len(waits) if waits else None,
                    inference_ms=infer_ms,callback_ms=1000*(perf_counter()-start),
                    **{k:sum(r["reason"]==k for r in bad) for k in ("invalid","duplicate","late")})
        write(tmp/"metrics.json",info)
        tmp.rename(dest)
        print("Lot",batch_id,"entrées",len(rows),"prévisions",len(new),"alertes",len(alerts),flush=True)
        if self.fail_after==batch_id:
            raise RuntimeError("INCIDENT_APRES_PUBLICATION")
