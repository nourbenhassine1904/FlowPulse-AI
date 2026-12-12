"""Préparation Spark puis publication locale sans seconde JVM."""
import argparse
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import re
import time
import uuid

from pyspark.sql import functions as F
from src.session import session

ROOT = Path("data/streaming")
START = "2018-03-09 12:00:00"
FMT = "%Y-%m-%d %H:%M:%S"


def root(run):
    if not re.fullmatch("[A-Za-z0-9_-]+",run):
        raise ValueError("Identifiant de session invalide")
    return ROOT/run


def now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def lines(path):
    return [json.loads(s) for s in path.read_text().splitlines()]


def write(path, obj):
    path.parent.mkdir(parents=True,exist_ok=True)
    path.write_text(json.dumps(obj,ensure_ascii=False,indent=2,allow_nan=False)+"\n")


def records(path, rows):
    path.write_text("".join(json.dumps(r,ensure_ascii=False,allow_nan=False)+"\n" for r in rows))


def event_id(t):
    return "ATR301-W-"+t


def init(spark, run, start=START, limit=48, end=None, size=12):
    base = root(run)
    t = datetime.fromisoformat(start)
    last = datetime.fromisoformat(end or "2018-09-30 23:00:00")
    if not datetime(2018,2,4,12) <= t <= last <= datetime(2018,9,30,23) or t.minute or t.second or t.microsecond:
        raise ValueError("Choisir une heure entière de la période test")
    if not 1 <= size <= 168 or limit < 1:
        raise ValueError("Taille ou limite invalide")
    if base.exists() or (Path("checkpoints")/run).exists():
        raise FileExistsError(run)
    silver = spark.read.parquet("data/silver")
    source = silver.filter(F.col("date_time").between(t-timedelta(hours=167),last)).selectExpr(
        "date_time","traffic_volume","temp_c temp_celsius","rain_1h","snow_1h","clouds_all","weather_main")
    warm, replay = [], []
    for row in source.orderBy("date_time").limit(limit+167).toLocalIterator():
        r = row.asDict()
        dt = r.pop("date_time")
        stamp = dt.strftime(FMT)
        r.update(event_id=event_id(stamp),sensor_id="ATR301",road_direction="W",event_time=stamp)
        if dt < t:
            warm.append(r)
        elif len(replay)<limit:
            replay.append(r)
    if not replay:
        raise ValueError("Aucune observation")
    base.mkdir(parents=True)
    for folder in ("incoming","staging","committed","progress"):
        (base/folder).mkdir()
    records(base/"warm.jsonl",warm)
    records(base/"source.jsonl",replay)
    write(base/"config.json",dict(run=run,start=str(t),end=str(last),size=size,
                                  observations=len(replay),warm=len(warm)))
    print(run,len(warm),"heures de contexte,",len(replay),"observations à publier")


def publish(base, name, rows):
    tick = time.perf_counter()
    tmp = base/"staging"/uuid.uuid4().hex
    records(tmp,rows)
    dest = base/"incoming"/name
    if dest.exists():
        raise FileExistsError(dest)
    tmp.rename(dest)
    write(base/"publication"/name,dict(file=name,rows=len(rows),published=now(),
                                      publication_ms=1000*(time.perf_counter()-tick)))


def replay(run, interval=15., files=None):
    base = root(run)
    data = lines(base/"source.jsonl")
    size = json.loads((base/"config.json").read_text())["size"]
    count = 0
    for j in range(0,len(data),size):
        name = f"{j:08}.json"
        if (base/"incoming"/name).exists():
            continue
        if files is not None and count>=files:
            break
        if count:
            time.sleep(max(.01,interval))
        rows = data[j:j+size]
        for r in rows:
            r["ingestion_time"] = now()
        publish(base,name,rows)
        count += 1
        print(name,rows[-1]["event_time"],len(rows),flush=True)
    return count


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("action",choices=["init","publish"])
    p.add_argument("run")
    p.add_argument("--start",default=START)
    p.add_argument("--end")
    p.add_argument("--limit",type=int,default=6000)
    p.add_argument("--size",type=int,default=12)
    p.add_argument("--files",type=int)
    p.add_argument("--interval",type=float,default=15.)
    a = p.parse_args()
    if a.action=="init":
        with session("FlowPulse-source") as spark:
            init(spark,a.run,a.start,a.limit,a.end,a.size)
    else:
        replay(a.run,a.interval,a.files)
