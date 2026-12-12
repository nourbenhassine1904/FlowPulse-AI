"""Extraction locale des seuls compteurs nécessaires, sans exporter les événements bruts."""
from collections import defaultdict
from contextlib import contextmanager
import json
import re
from pathlib import Path


@contextmanager
def settings(spark, **values):
    old = {k:spark.conf.get(k) for k in values}
    try:
        for k,v in values.items():
            spark.conf.set(k,str(v).lower())
        yield
    finally:
        for k,v in old.items():
            spark.conf.set(k,v)


def sanitize(s):
    s = s.replace(str(Path.cwd()),"<projet>")
    s = re.sub(r'file:[^\]\s,]+','<source>',s)
    return re.sub(r'\b(?:\d{1,3}\.){3}\d{1,3}\b','<adresse>',s)


def plan(df):
    return sanitize(df._jdf.queryExecution().executedPlan().toString())


def storage(sc):
    rows = sc._jsc.sc().getRDDStorageInfo()
    return dict(memory_bytes=sum(r.memSize() for r in rows),disk_bytes=sum(r.diskSize() for r in rows),
                cached_partitions=sum(r.numCachedPartitions() for r in rows))


def parse_events(path):
    groups = defaultdict(lambda:dict(jobs=0,stages=0,tasks=0,shuffle_read=0,shuffle_write=0,
        spill_memory=0,spill_disk=0,gc_ms=0,executor_ms=0,input_bytes=0,stage_tasks=[],reads=[]))
    stages = {}
    executors = set()
    sql = 0
    with path.open() as f:
        for line in f:
            e = json.loads(line)
            name = e["Event"]
            if name.endswith("SparkListenerSQLExecutionStart"):
                sql += 1
            if name in ("SparkListenerJobStart","SparkListenerStageSubmitted"):
                key = (e.get("Properties") or {}).get("spark.jobGroup.id","setup")
                if name.endswith("JobStart"):
                    groups[key]["jobs"] += 1
                else:
                    stage = e["Stage Info"]
                    stages[stage["Stage ID"]] = key
                    groups[key]["stages"] += 1
                    groups[key]["stage_tasks"].append(stage["Number of Tasks"])
            if name!="SparkListenerTaskEnd":
                continue
            executors.add(e["Task Info"]["Executor ID"])
            g = groups[stages.get(e["Stage ID"],"setup")]
            m = e.get("Task Metrics") or {}
            r = m.get("Shuffle Read Metrics",{})
            read = r.get("Local Bytes Read",0)+r.get("Remote Bytes Read",0)
            g["tasks"] += 1
            g["shuffle_read"] += read
            g["reads"].append(read)
            g["shuffle_write"] += m.get("Shuffle Write Metrics",{}).get("Shuffle Bytes Written",0)
            g["input_bytes"] += m.get("Input Metrics",{}).get("Bytes Read",0)
            for k,field in [("spill_memory","Memory Bytes Spilled"),("spill_disk","Disk Bytes Spilled"),
                            ("gc_ms","JVM GC Time"),("executor_ms","Executor Run Time")]:
                g[k] += m.get(field,0)
    for g in groups.values():
        reads = g.pop("reads")
        g["max_task_read_bytes"] = max(reads,default=0)
    return dict(executors=len(executors),sql_executions=sql,groups=dict(groups))
