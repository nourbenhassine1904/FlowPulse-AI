"""Supervision passive. Instantané des lots atomiques et des sorties Spark validées."""
from src.streaming.progression import drained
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


def active(base):
    lock = base/"engine.lock"
    if lock.exists():
        with lock.open() as f:
            try:
                fcntl.flock(f, fcntl.LOCK_SH | fcntl.LOCK_NB)
            except BlockingIOError:
                return True
    return False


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
        if d.is_symlink() or not re.fullmatch(r"\d{12}",d.name) or not (d/"metrics.json").is_file():
            continue
        m = json.loads((d/"metrics.json").read_text())
        if int(d.name) != m["batch_id"] or m["batch_id"] != len(metrics):
            raise ValueError("Identifiant incohérent")
        metrics.append(m)
        for name in names:
            path = d/(name+".jsonl")
            if path.is_symlink():
                raise ValueError("Lien inattendu dans un lot")
            records = [json.loads(line) for line in path.read_text().splitlines() if line] if path.exists() else []
            count = {"accepted":"predictions", "evaluations":"evaluated"}.get(name,name)
            if (name != "accepted" or "inputs" in m) and m.get(count,len(records)) != len(records):
                raise ValueError("Lot incomplet")
            rows[name].extend(records)
    result = {k:pd.DataFrame(v) for k,v in rows.items()}
    for k,field in zip(names,("event_time","forecast_origin","alert_id","target_time")):
        df = result[k]
        if not df.empty and df[field].duplicated().any():
            raise ValueError("Doublons dans les lots publiés")
    if sum(m["predictions"] for m in metrics) != len(rows["predictions"]) or sum(
            m["alerts"] for m in metrics) != len(rows["alerts"]):
        raise ValueError("Lot incomplet")
    trace = []
    progress = []
    for f in sorted((base/"progress").glob("*.json")):
        if not re.fullmatch(r"(forecast|fixed|sliding)-[\da-f-]+-\d{12}.json",f.name):
            continue
        p = json.loads(f.read_text())
        progress.append(p)
        op = (p["stateOperators"] or [{}])[0]
        trace.append(dict(timestamp=p["timestamp"],query=p["name"],batch=p["batchId"],trigger_ms=p["triggerExecution"],
                          rows_s=p["processedRowsPerSecond"],watermark=(p["eventTime"] or {}).get("watermark"),
                          state=op.get("numRowsTotal"),removed=op.get("numRowsRemoved"),
                          memory_bytes=op.get("memoryUsedBytes")))
    trace.sort(key=lambda r:(pd.Timestamp(r["timestamp"]),r["batch"],r["query"]))
    expected = json.loads((base/"config.json").read_text())["observations"]
    received = len(rows["accepted"]) == expected > 0
    complete = received and drained(progress, expected)
    running = active(base)
    state = ("Active" if running else "Terminée" if complete else
             "Interrompue" if metrics or (base/"engine.lock").exists() else "Inactive")
    return dict(**result,metrics=pd.DataFrame(metrics),progress=pd.DataFrame(trace),
                status=state,received=received,drained=complete,expected=expected)
