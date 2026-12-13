"""Campagne batch. Les seules collectes concernent au plus 168 groupes."""
from src.artifacts import thresholds
import argparse
from contextlib import contextmanager
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
import shutil
from time import perf_counter, sleep
import uuid

from pyspark import StorageLevel
from pyspark.sql import functions as F
from src.session import session
from src.features import build_features
from . import OUT, LOCAL
from . import workloads as w
from .observability import settings, plan, storage

AQE = "spark.sql.adaptive.enabled"
SHUFFLE = "spark.sql.shuffle.partitions"
BROADCAST = "spark.sql.autoBroadcastJoinThreshold"
N = 40575


def stamp():
    return datetime.now(timezone.utc).isoformat()


@contextmanager
def retained(frame, mode):
    if mode=="cache":
        frame.cache()
    elif mode=="persist":
        frame.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        yield frame
    finally:
        if mode!="none":
            frame.unpersist(blocking=True)


def identity(rows):
    return sha256(json.dumps(sorted(tuple(r) for r in rows)).encode()).hexdigest()


class Campaign:
    def __init__(self,spark,directory):
        self.high_threshold = thresholds()["p75"]
        self.spark,self.directory = spark,directory
        self.sc = spark.sparkContext
        self.silver = spark.read.parquet("data/silver")
        self.inputs = self.silver.rdd.getNumPartitions()
        self.plans = directory/"plans"
        self.plans.mkdir()
        self.start = perf_counter()
        self.iteration = 0
        self.expected = {}

    def measure(self,key,build,group=None,n=N,action=None,cache=False,inputs=None):
        if perf_counter()-self.start>1200:
            raise TimeoutError("Budget batch de 20 minutes atteint")
        code = f"{key}-{self.iteration}"
        self.sc.setJobGroup(code,code)
        row = dict(id=code,case=key,iteration=self.iteration,date=stamp(),rows=n,
            input_partitions=inputs or self.inputs,cores=self.sc.defaultParallelism,
            shuffle=int(self.spark.conf.get(SHUFFLE)),aqe=self.spark.conf.get(AQE),
            auto_broadcast=self.spark.conf.get(BROADCAST),status="ok")
        try:
            t = perf_counter()
            query = build()
            row["build_ms"] = (perf_counter()-t)*1000
            t = perf_counter()
            rows = action(query) if action else query.collect()
            row["ms"] = (perf_counter()-t)*1000
            if self.iteration==1:
                (self.plans/(key+".txt")).write_text(plan(query)+"\n")
            if cache:
                row.update(storage(self.sc))
            if rows:
                row["result"] = identity(rows)
                row["volume"] = sum(r["volume"] for r in rows)
                row["matched"] = sum(r["n"] for r in rows)
                if key.startswith("layout"):
                    row["partition_rows"] = [r.n for r in sorted(rows)]
                if group and self.expected.setdefault(group,row["result"])!=row["result"]:
                    raise ValueError("Résultats divergents : "+key)
                if key.startswith("scale_"):
                    factor = n//N
                    signature = [(r.n/factor,r.volume/factor) for r in sorted(rows)]
                    op = key.split("_")[1]
                    if self.expected.setdefault(("scale",op),signature)!=signature:
                        raise ValueError(key)
                if key.startswith("layout") and (row["matched"],row["volume"])!=(N,self.total):
                    raise ValueError(key)
            return row
        except Exception as exc:
            row.update(status="error",error=type(exc).__name__)
            raise
        finally:
            self.sc.setLocalProperty("spark.jobGroup.id",None)
            self.sc.setLocalProperty("spark.job.description",None)
            with (self.directory/"runs.jsonl").open("a") as f:
                print(json.dumps(row),file=f)
            print(code,round(row.get("ms",0),1),row["status"],flush=True)

    def formats(self):
        base = w.projection(self.silver)
        sizes = {}
        for fmt in self.order(["csv","parquet"]):
            path = self.directory/f"{fmt}_{self.iteration}"
            self.measure("write_"+fmt,lambda: w.projection(self.silver),
                         action=lambda df:w.write(df,path,fmt))
            sizes[fmt] = sum(f.stat().st_size for f in path.glob("part-*"))
            def source():
                return w.read(self.spark,path,fmt,base.schema)
            df = source()
            parts = df.rdd.getNumPartitions()
            if not self.iteration:
                if base.exceptAll(df).count() or df.exceptAll(base).count():
                    raise ValueError("Export non réversible")
            for op,func in dict(full=w.digest,project=lambda d:w.digest(d.select("traffic_volume")),
                                filter=lambda d:w.digest(d.filter(F.col('traffic_volume') >= self.high_threshold)),
                                hourly=w.aggregate).items():
                self.measure(op+"_"+fmt,lambda:func(source()),"format_"+op,inputs=parts)
        (self.directory/f"sizes{self.iteration}.json").write_text(json.dumps(sizes))

    def cache(self):
        for mode in self.order(["none","cache","persist"]):
            with retained(w.enriched(self.silver),mode) as source:
                for j in range(4):
                    self.measure(f"cache_{mode}_{j}",lambda:w.reuse(source),"cache",cache=True)
            if storage(self.sc)["cached_partitions"]:
                raise RuntimeError("Cache non libéré")

    def shuffle(self):
        for count in self.order([2,4,8,16,32,200]):
            with settings(self.spark,**{AQE:False,SHUFFLE:count,BROADCAST:-1}):
                self.measure(f"agg_{count}",lambda:w.aggregate(self.silver),"agg")
                self.measure(f"join_{count}",lambda:w.join(self.silver),"join")
        for adaptive in self.order([False,True]):
            with settings(self.spark,**{AQE:adaptive,SHUFFLE:32,BROADCAST:-1}):
                for label,func in [("agg",w.aggregate),("join",w.join)]:
                    self.measure(f"aqe_{label}_{int(adaptive)}",lambda:func(self.silver),label)
        with settings(self.spark,**{AQE:False,BROADCAST:-1}):
            for mode in self.order(["merge","broadcast"]):
                self.measure(mode,lambda:w.join(self.silver,mode=="broadcast"),"join")
            for mode in self.order(["original","repartition","coalesce"]):
                self.measure("layout_"+mode,lambda:w.layout(self.silver if mode=="original"
                             else getattr(self.silver,mode)(2)))

    def order(self,items):
        return items[::-1] if self.iteration%2==0 else items

    def scale(self):
        for factor in self.order(w.SIZES):
            for op in ("aggregate","filter","join"):
                self.measure(f"scale_{op}_{factor}",
                    lambda:w.scale_query(w.replicate(self.silver,factor),op,self.high_threshold),n=N*factor)

    def execute(self):
        self.total = self.silver.agg(F.sum("traffic_volume")).first()[0]
        for i in range(4):
            self.iteration = i
            self.formats()
            self.cache()
            self.shuffle()
            self.scale()
            self.measure("features",lambda:w.digest(build_features(self.silver).selectExpr(
                "lag_1h as traffic_volume","lag_168h","rolling_mean_24h","rolling_count_24h")),"features")


def main(hold):
    if not 0<=hold<=3600:
        raise ValueError("Durée UI hors limites")
    LOCAL.mkdir(parents=True,exist_ok=True)
    if shutil.disk_usage(LOCAL).free<2*1024**3:
        raise RuntimeError("Moins de 2 Gio disponibles")
    directory = LOCAL/("batch_"+uuid.uuid4().hex)
    directory.mkdir()
    started = perf_counter()
    with session("FlowPulse-Performance",event_dir=directory/"events") as spark:
        sc = spark.sparkContext
        meta = dict(startup_ms=(perf_counter()-started)*1000,date=stamp(),spark=spark.version,
                    master=sc.master,cores=sc.defaultParallelism,driver=sc.getConf().get("spark.driver.memory"),
                    application=sc.applicationId)
        (directory/"meta.json").write_text(json.dumps(meta))
        print("Spark UI",sc.uiWebUrl,"application",sc.applicationId,flush=True)
        initial = [spark.conf.get(k) for k in (AQE,SHUFFLE,BROADCAST)]
        Campaign(spark,directory).execute()
        if initial!=[spark.conf.get(k) for k in (AQE,SHUFFLE,BROADCAST)]:
            raise RuntimeError("Configuration non restaurée")
        if hold:
            with retained(w.enriched(spark.read.parquet("data/silver")),"cache") as cached:
                w.reuse(cached).collect()
                print("Spark UI",sc.uiWebUrl,"attente",hold,"s",flush=True)
                sleep(hold)
    from .report import export
    export(directory,OUT)


if __name__=="__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--hold",type=int,default=0)
    main(parser.parse_args().hold)
