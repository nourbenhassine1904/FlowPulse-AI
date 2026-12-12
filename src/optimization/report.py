"""Export public par liste blanche, sans identifiant Spark ni chemin local."""
import argparse
import csv
import json
import math
from pathlib import Path
from statistics import median, pstdev
from . import OUT
from .observability import parse_events


def summary(values):
    if not values or any(v<=0 or not math.isfinite(v) for v in values):
        raise ValueError("Durées positives et finies requises")
    return dict(repetitions=len(values),median_ms=median(values),min_ms=min(values),
                max_ms=max(values),sd_ms=pstdev(values))


def speedup(reference, candidate):
    summary([reference,candidate])
    return reference/candidate


def save(path,data):
    path.write_text(json.dumps(data,indent=2,ensure_ascii=False,allow_nan=False)+"\n")


def csvfile(path,rows):
    fields = list(dict.fromkeys(k for row in rows for k in row))
    with path.open("w",newline="") as f:
        writer = csv.DictWriter(f,fieldnames=fields,lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def aggregate(rows):
    stats = {}
    for case in sorted({r["case"] for r in rows}):
        runs = [r for r in rows if r["case"]==case and r["iteration"]]
        result = summary([r["ms"] for r in runs])
        for k in ("jobs","stages","tasks","shuffle_read","shuffle_write","gc_ms","input_bytes",
                  "build_ms","memory_bytes","disk_bytes","cached_partitions","last_tasks"):
            if k in runs[0]:
                result[k] = median(r[k] for r in runs)
        result.update(rows=runs[0]["rows"],rows_s=runs[0]["rows"]*1000/result["median_ms"])
        stats[case] = result
    return stats


def comparisons(stats):
    pairs = {"storage_"+k:[k+"_csv",k+"_parquet"] for k in ("write","full","project","filter","hourly")}
    pairs.update(cache=["cache_none_total","cache_cache_total","cache_persist_total"],
                 join_strategy=["merge","broadcast"],layout=["layout_original","layout_coalesce","layout_repartition"])
    for op in ["agg","join"]:
        pairs["aqe_"+op] = [f"aqe_{op}_{k}" for k in (0,1)]
        pairs["partitions_"+op] = [f"{op}_{k}" for k in (8,2,4,16,32,200)]
    output = {}
    for name,keys in pairs.items():
        times = {k:stats[k]["median_ms"] for k in keys}
        output[name] = dict(reference=keys[0],fastest=min(times,key=times.get),
                            speedups={k:speedup(times[keys[0]],v) for k,v in times.items()})
    return output


def export(directory,out=OUT):
    meta = json.loads((directory/"meta.json").read_text())
    app = meta.pop("application")
    events = parse_events(directory/"events"/app)
    rows = [json.loads(line) for line in (directory/"runs.jsonl").read_text().splitlines()]
    if len(rows)!=4*56 or any(r["status"]!="ok" for r in rows):
        raise ValueError(f"Campagne incomplète, {len(rows)} actions")
    out.mkdir(parents=True,exist_ok=True)
    (out/"plans").mkdir(exist_ok=True)
    for p in (directory/"plans").glob("*.txt"):
        text = p.read_text()
        if "/home/" in text or "file:/" in text:
            raise ValueError("Plan non anonymisé")
        (out/"plans"/p.name).write_text(text)
    for row in rows:
        counts = events["groups"][row["id"]]
        row.update(counts,last_tasks=counts["stage_tasks"][-1],plan="plans/"+row["case"]+".txt",
                   rows_s=1000*row["rows"]/row["ms"])
    stats = aggregate(rows)
    for mode in ("none","cache","persist"):
        selected = [r for r in rows if r["case"].startswith("cache_"+mode+"_")]
        for phase,start in (("total",0),("reuse",1)):
            stats[f"cache_{mode}_{phase}"] = summary([
                sum(r["ms"] for r in selected if r["iteration"]==i and int(r["case"][-1])>=start)
                for i in (1,2,3)])
    sizes = [json.loads((directory/f"sizes{i}.json").read_text()) for i in (1,2,3)]
    save(out/"storage_comparison.json",dict(bytes=sizes,codec=dict(csv="none",parquet="snappy"),
        exact_round_trip=True,times={k:v for k,v in stats.items() if k.endswith(("_csv","_parquet"))}))
    recommendations = comparisons(stats)
    save(out/"optimization_recommendations.json",recommendations)
    save(out/"benchmark_summary.json",dict(version=1,environment=meta,measurements=stats))
    save(out/"spark_metrics.json",events)
    csvfile(out/"benchmark_results.csv",rows)
    csvfile(out/"scalability_results.csv",[dict(case=k,**v) for k,v in stats.items() if k.startswith("scale_")])


if __name__=="__main__":
    p = argparse.ArgumentParser()
    p.add_argument("directory",type=Path)
    export(p.parse_args().directory)
