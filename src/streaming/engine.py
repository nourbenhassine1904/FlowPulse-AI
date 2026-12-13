"""Moteur local. Une instance par run, trois checkpoints indépendants."""
from src.artifacts import thresholds, verified_manifest
import argparse
import fcntl
import json
from pathlib import Path
import time

from pyspark.sql import functions as F
from src.inference import load
from src.session import session
from .replay import root, write, lines
from .state import EVENT, Commit
from .windows import aggregates


def launch(spark,base,name,once,files,watermark,period,commit=None,source=None,q=None):
    if commit:
        raw = spark.readStream.option("maxFilesPerTrigger",files).text(str(base/"incoming"))
        events = raw.select(F.col("value").alias("raw"), F.from_json("value",EVENT,
            {"columnNameOfCorruptRecord":"_corrupt"}).alias("event")).select("raw","event.*")
        sink = events.writeStream.foreachBatch(commit)
    else:
        stream = aggregates(spark,source or base/"committed",name,watermark,files,q)
        sink = stream.writeStream.format("parquet").outputMode("append").option("path",str(base/name))
    writer = sink.queryName(name).option("checkpointLocation",str(Path("checkpoints")/base.name/name))
    return (writer.trigger(availableNow=True) if once else writer.trigger(processingTime=period)).start()


def progress(query,base):
    for p in query.recentProgress:
        # Un sondage sans exécution peut porter le numéro du prochain vrai lot.
        if "addBatch" not in (p.get("durationMs") or {}):
            continue
        path = base/"progress"/f"{query.name}-{p['runId']}-{p['batchId']:012}.json"
        if path.exists():
            continue
        entry = {k:p.get(k) for k in ("id","runId","name","batchId","timestamp","numInputRows",
            "inputRowsPerSecond","processedRowsPerSecond","durationMs","eventTime","stateOperators")}
        entry["session"] = base.name
        entry["triggerExecution"] = (p.get("durationMs") or {}).get("triggerExecution")
        if query.name=="forecast":
            file = base/"committed"/f"{p['batchId']:012}"/"metrics.json"
            if file.exists():
                entry["business"] = json.loads(file.read_text())
        temp = path.with_suffix(".tmp")
        write(temp,entry)
        temp.rename(path)


def wait(queries,base,started=None):
    try:
        while any(q.isActive for q in queries):
            for q in queries:
                progress(q,base)
                if q.exception():
                    q.awaitTermination()
            stop = base/"stop.request"
            if started and stop.exists() and stop.stat().st_mtime_ns >= started:
                return
            time.sleep(.5)
        for q in queries:
            q.awaitTermination()
    finally:
        for q in queries:
            if q.isActive:
                q.stop()
            progress(q,base)


def status(base):
    dirs = sorted((base/"committed").glob("[0-9]*"))
    if not dirs:
        print("En attente d’observations")
        return
    last = json.loads((dirs[-1]/"state.json").read_text())["last"]
    print("Dernier lot",dirs[-1].name,"événements",sum(json.loads((d/"metrics.json").read_text())["inputs"] for d in dirs))
    if last:
        print(last["forecast_origin"],last["observed_volume_at_origin"],"→ H+1",
              round(last["predicted_volume"],1),last["predicted_risk"])
    alert = next((lines(d/"alerts.jsonl")[-1] for d in reversed(dirs) if (d/"alerts.jsonl").exists()),None)
    print("Dernière alerte",alert and (alert["target_time"],alert["explanation"]))


def bind_session(base, config):
    settings = base/"engine.json"
    if settings.exists():
        if json.loads(settings.read_text()) != config:
            raise ValueError("Ancienne session ou configuration différente. Nouvelle session requise.")
    elif any((base/"committed").iterdir()) or (Path("checkpoints")/base.name).exists():
        raise ValueError("Identité du modèle manquante. Nouvelle session requise.")
    else:
        temp = settings.with_suffix(".tmp")
        write(temp,config)
        temp.rename(settings)


def run(spark,run_id,once=True,files=1,watermark="2 hours",period="12 seconds",
        bundle=None,fail_after=None,windows=True):
    started = time.time_ns()
    base = root(run_id)
    if not 1<=files<=24:
        raise ValueError("Choisir 1 à 24 fichiers par trigger")
    with (base/"engine.lock").open("a") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        bundle = bundle or load()
        q = thresholds()
        manifest = verified_manifest()
        if bundle[1] != manifest:
            raise ValueError("Champion différent du modèle chargé")
        config = dict(watermark=watermark,version=manifest["version"],thresholds=q,
                      model_sha256=manifest["model_sha256"], inference=manifest["config"])
        bind_session(base, config)
        commit = Commit(base,bundle,q,fail_after)
        queries = []
        try:
            for name in (["forecast","fixed","sliding"] if windows else ["forecast"]):
                query = launch(spark,base,name,once,files,watermark,period,commit if name=="forecast" else None,q=q)
                queries.append(query)
                if once:
                    wait([query],base)
            if not once:
                wait(queries,base,started)
        finally:
            for query in queries:
                if query.isActive:
                    query.stop()
        status(base)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("run")
    p.add_argument("--once",action="store_true")
    p.add_argument("--stop",action="store_true")
    p.add_argument("--status",action="store_true")
    p.add_argument("--files",type=int,default=1)
    p.add_argument("--watermark",default="2 hours")
    p.add_argument("--period",default="12 seconds")
    a = p.parse_args()
    if a.stop:
        (root(a.run)/"stop.request").touch()
    elif a.status:
        status(root(a.run))
    else:
        with session("FlowPulse-Streaming") as spark:
            print("Spark UI",spark.sparkContext.uiWebUrl,flush=True)
            try:
                run(spark,a.run,a.once,a.files,a.watermark,a.period)
            except KeyboardInterrupt:
                print("Arrêt demandé")
