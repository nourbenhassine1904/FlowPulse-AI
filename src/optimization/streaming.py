"""Charge offerte identique, traitement H+1 puis drainage des fenêtres."""
from datetime import datetime, timezone
import json
from pathlib import Path
from statistics import median, pstdev
from time import time, monotonic, sleep
from uuid import uuid4

from src.inference import load
from src.session import session
from src.streaming.engine import launch, wait, progress
from src.streaming.replay import root, init, replay, lines, write
from src.streaming.state import Commit
from src.streaming.monitoring import table
from . import OUT, LOCAL


def fresh():
    return "perf_"+uuid4().hex


def trial(spark,bundle,size,n=48,period=1):
    run = fresh()
    init(spark,run,limit=n,size=size)
    base = root(run)
    thresholds = json.loads(Path("results/congestion/congestion_thresholds.json").read_text())
    commit = Commit(base,bundle,thresholds)
    ends = {}

    def record(df,index):
        commit(df,index)
        ends[index] = time()

    date = datetime.now(timezone.utc).isoformat()
    query = launch(spark,base,"forecast",False,1,"2 hours",f"{period} seconds",record)
    try:
        replay(run,interval=size/4)
        deadline = monotonic()+180
        while len(ends)<n//size:
            if not query.isActive:
                query.awaitTermination()
                raise RuntimeError("Flux interrompu")
            if monotonic()>deadline:
                raise TimeoutError("Budget de drainage dépassé")
            sleep(.1)
        query.processAllAvailable()
    finally:
        query.stop()
        progress(query,base)
    for kind in ("fixed","sliding"):
        wait([launch(spark,base,kind,True,1,"2 hours","1 second")],base)
    trace = [json.loads(p.read_text()) for p in sorted((base/"progress").glob("*.json"))]
    inputs = [datetime.fromisoformat(r["ingestion_time"]).timestamp() for r in table(base,"accepted")]
    forecasts = table(base,"predictions")
    signature = [(r["forecast_origin"],r["predicted_volume"],r["predicted_risk"],r["alert_id"]) for r in forecasts]
    if len(inputs)!=n or len(signature)!=n:
        raise ValueError("Rejeu incomplet")
    latency = [1000*(ends[r["batch_id"]]-t) for r,t in zip(forecasts,inputs)]
    metrics = [json.loads(p.read_text()) for p in sorted((base/"committed").glob("*/metrics.json"))]
    windows = {kind:[dict(batch=p["batchId"],rows=op["numRowsTotal"],removed=op["numRowsRemoved"],
                          dropped=op["numRowsDroppedByWatermark"],memory_bytes=op["memoryUsedBytes"])
                    for p in trace if p["name"]==kind for op in p["stateOperators"]]
               for kind in ("fixed","sliding")}
    triggers = [p["triggerExecution"] for p in trace if p["name"]=="forecast"]
    return signature,dict(size=size,trigger_s=period,publication_interval_s=size/4,date=date,status="ok",
        predictions=n,alerts=len(table(base,"alerts")),batches=len(metrics),
        inference_ms=[m["inference_ms"] for m in metrics],callback_ms=[m["callback_ms"] for m in metrics],
        trigger_ms=triggers,latency_ms=median(latency),max_latency_ms=max(latency),
        wait_ms=median(m["ingestion_wait_s"]*1000 for m in metrics),
        active_rows_s=1000*n/sum(m["callback_ms"] for m in metrics),
        wall_rows_s=n/(max(ends.values())-min(inputs)),state=windows)


def run(spark):
    bundle = load()
    trial(spark,bundle,12,12)
    reference = None
    results = []
    for i,order in enumerate(((4,12,24),(12,24,4),(24,4,12)),1):
        for size in order:
            sign, row = trial(spark,bundle,size)
            reference = reference or sign
            if reference!=sign:
                raise ValueError("Écart entre les configurations")
            results.append(dict(round=i,**row))
            write(LOCAL/"stream_partial.json",results)
            print("Mesure",i,size,row["latency_ms"],flush=True)
    summary = []
    for size in (4,12,24):
        sample = [row for row in results if row["size"]==size]
        record = dict(size=size,repetitions=len(sample))
        for k in ("inference_ms","callback_ms","trigger_ms","latency_ms","max_latency_ms","wait_ms","active_rows_s","wall_rows_s"):
            vals = [median(r[k]) if isinstance(r[k],list) else r[k] for r in sample]
            record[k] = dict(median=median(vals),min=min(vals),max=max(vals),sd=pstdev(vals))
        summary.append(record)
    write(OUT/"streaming_benchmark.json",dict(summary=summary,runs=results,identical=True))


if __name__=="__main__":
    with session("FlowPulse-stream-perf") as spark:
        run(spark)
