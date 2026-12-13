"""Supervision passive. Instantané des lots atomiques et des sorties Spark validées."""
import fcntl
import json
import re
from pathlib import Path
import pandas as pd
from app.data_access import ROOT

STREAM = ROOT / "data/streaming"


def sessions():
    paths = [p.parent for p in STREAM.glob("*/config.json")
             if re.fullmatch(r"[A-Za-z0-9_-]+",p.parent.name) and not p.parent.is_symlink()]
    return sorted(paths,key=lambda p:p.stat().st_mtime_ns,reverse=True)


def status(base, total):
    lock = base/"engine.lock"
    if lock.exists():
        with lock.open() as f:
            try:
                fcntl.flock(f, fcntl.LOCK_SH | fcntl.LOCK_NB)
            except BlockingIOError:
                return "Active"
    expected = json.loads((base/"config.json").read_text())["observations"]
    if total >= expected > 0:
        return "Terminée · observations reçues"
    return "Interrompue" if total else "Inactive"


def windows(folder):
    parts = set()
    for f in (folder/"_spark_metadata").glob("*"):
        if re.fullmatch(r"\d+(\.compact)?", f.name):
            for line in f.read_text().splitlines()[1:]:
                entry = json.loads(line)
                if entry.get("action") == "add":
                    parts.add(folder/Path(entry["path"]).name)
    if not parts:
        return pd.DataFrame()
    return pd.read_parquet(sorted(parts)).sort_values("start")


def snapshot(base):
    names = ("accepted","predictions","alerts","evaluations")
    rows = {k:[] for k in names}
    metrics = []
    for d in sorted((base/"committed").glob("*")):
        if not re.fullmatch(r"\d{12}",d.name) or not (d/"metrics.json").is_file():
            continue
        m = json.loads((d/"metrics.json").read_text())
        if int(d.name) != m["batch_id"]:
            raise ValueError("Identifiant incohérent")
        metrics.append(m)
        for name in names:
            path = d/(name+".jsonl")
            if path.exists():
                rows[name].extend(json.loads(line) for line in path.read_text().splitlines() if line)
    result = {k:pd.DataFrame(v) for k,v in rows.items()}
    for k,field in zip(names,("event_time","forecast_origin","alert_id","target_time")):
        df = result[k]
        if not df.empty and df[field].duplicated().any():
            raise ValueError("Doublons dans les lots publiés")
    if sum(m["predictions"] for m in metrics) != len(rows["predictions"]) or sum(
            m["alerts"] for m in metrics) != len(rows["alerts"]):
        raise ValueError("Lot incomplet")
    trace = []
    for f in sorted((base/"progress").glob("*.json")):
        if not re.fullmatch(r"(forecast|fixed|sliding)-[\da-f-]+-\d{12}.json",f.name):
            continue
        p = json.loads(f.read_text())
        op = (p["stateOperators"] or [{}])[0]
        trace.append(dict(query=p["name"],batch=p["batchId"],trigger_ms=p["triggerExecution"],
                          rows_s=p["processedRowsPerSecond"],watermark=(p["eventTime"] or {}).get("watermark"),
                          state=op.get("numRowsTotal"),removed=op.get("numRowsRemoved"),
                          memory_bytes=op.get("memoryUsedBytes")))
    return dict(**result,metrics=pd.DataFrame(metrics),progress=pd.DataFrame(trace),
                status=status(base,len(rows["accepted"])))
