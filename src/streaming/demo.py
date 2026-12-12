"""Scénario reproductible de reprise, uniquement sur une nouvelle session."""
import json
from pathlib import Path
import time
import argparse
from pyspark.errors import StreamingQueryException
from src.session import session
from src.inference import load
from .replay import init,replay,root,lines,publish,write
from .engine import run,launch,wait


def scenario(spark,run_id):
    init(spark,run_id)
    base = root(run_id)
    bundle = load()
    replay(run_id,0,2)
    try:
        run(spark,run_id,bundle=bundle,fail_after=1,windows=False)
    except StreamingQueryException as exc:
        if "INCIDENT_APRES_PUBLICATION" not in str(exc):
            raise
    else:
        raise AssertionError("Incident non déclenché")
    check = Path("checkpoints")/run_id/"forecast"/"commits"
    before = (base/"committed"/f"{1:012}"/"predictions.jsonl")
    snapshot = before.read_bytes()
    report = dict(incident_after_publication=True,spark_commit_before=(check/"1").exists())
    run(spark,run_id,bundle=bundle,windows=False)
    report.update(spark_commit_after=(check/"1").exists(),unchanged=snapshot==before.read_bytes())
    replay(run_id,0)
    first = lines(base/"incoming/00000000.json")[0]
    duplicate = lines(base/"incoming/00000012.json")[0]
    earlier = lines(base/"warm.jsonl")[-1]
    time.sleep(.01)
    publish(base,"99999999.json",[first,duplicate,{**first,"traffic_volume":-1},
        {**earlier,"ingestion_time":first["ingestion_time"]},"malformed"])
    run(spark,run_id,bundle=bundle)
    report["batches_after_restart"] = len(list((base/"committed").iterdir()))
    write(base/"recovery.json",report)
    # Sonde isolée : le retard est soumis directement à une fenêtre Spark.
    probe = base/"probe_input"
    for i,folder in enumerate(sorted((base/"committed").glob("*/accepted.jsonl"))):
        time.sleep(.01)
        path = probe/str(i)
        path.mkdir(parents=True)
        (path/"accepted.jsonl").write_bytes(folder.read_bytes())
    def drain():
        wait([launch(spark,base,"probe",True,1,"2 hours","5 seconds",source=probe)],base)
    drain()
    (probe/"late").mkdir()
    (probe/"late"/"accepted.jsonl").write_text(json.dumps(first)+"\n")
    drain()


if __name__=="__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("run")
    name = parser.parse_args().run
    with session("FlowPulse-Reprise") as s:
        print("Spark UI",s.sparkContext.uiWebUrl,flush=True)
        scenario(s,name)
