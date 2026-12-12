"""Audit indépendant des sorties durables. Le moteur ne lit jamais Gold."""
import argparse
import json
import math
from pathlib import Path
from statistics import mean
from pyspark.sql import functions as F
from src.session import session
from .replay import root, lines, records, write

OUT = Path("results/streaming")
TOLERANCE = 1e-7


def table(base, name):
    return [r for p in sorted((base/"committed").glob("*/"+name+".jsonl")) for r in lines(p)]


def parity(spark, base):
    pred = spark.read.json(str(base/"committed/*/predictions.jsonl")).selectExpr(
        "cast(forecast_origin as timestamp_ntz) forecast_origin","predicted_volume","predicted_risk","alert_id")
    gold = spark.read.parquet("data/gold/predictions").filter("split='test'").selectExpr(
        "forecast_origin","prediction","predicted_level","alert_id batch_alert")
    comp = pred.join(gold,"forecast_origin")
    return comp.selectExpr("count(*) compared","max(abs(prediction-predicted_volume)) max_absolute_difference",
        f"count_if(abs(prediction-predicted_volume)>{TOLERANCE}) divergent",
        "count_if(predicted_level!=predicted_risk) wrong_level",
        "count_if(not (batch_alert <=> alert_id)) wrong_alert").first().asDict() | dict(tolerance=TOLERANCE)


def inspect(spark,run,out=OUT):
    base = root(run)
    progress = sorted([json.loads(p.read_text()) for p in (base/"progress").glob("*.json")],
                      key=lambda r:(r["name"],r["batchId"]))
    batches = [json.loads(p.read_text()) for p in sorted((base/"committed").glob("*/metrics.json"))]
    pred,alerts,ev,obs = (table(base,k) for k in ("predictions","alerts","evaluations","accepted"))
    if not pred:
        raise ValueError("Aucune prévision")
    active = [m for m in batches if m["predictions"]]
    result = {k:sum(m[k] for m in batches) for k in ("inputs","invalid","late","duplicate")}
    result.update(run=run,batches=len(batches),active_batches=len(active),observations=len(obs),
        predictions=len(pred),alerts=len(alerts),first_origin=pred[0]["forecast_origin"],
        last_origin=pred[-1]["forecast_origin"],inference_ms=[m["inference_ms"] for m in active],
        mean_ingestion_wait_s=mean(m["ingestion_wait_s"] for m in active),
        mean_callback_ms=mean(m["callback_ms"] for m in active),
        callback_rows_s=len(pred)*1000/sum(m["callback_ms"] for m in active))
    publications = [json.loads(p.read_text()) for p in (base/"publication").glob("*.json")]
    if publications:
        result.update(published_rows=sum(r["rows"] for r in publications),
                      mean_publication_ms=mean(r["publication_ms"] for r in publications))
    for kind in ("fixed","sliding","probe"):
        parts = [p for p in progress if p["name"]==kind]
        if not parts:
            continue
        result[kind] = dict(batches=len(parts),watermark=parts[-1]["eventTime"]["watermark"],
            dropped=sum(op["numRowsDroppedByWatermark"] for p in parts for op in p["stateOperators"]))
        if list((base/kind).glob("*.parquet")):
            frame = spark.read.parquet(str(base/kind))
            result[kind].update(frame.selectExpr("count(*) windows","sum(observations) contributions",
                "max(max_volume) maximum","sum(high_count) high_contributions",
                "count(distinct start) unique_windows").first().asDict())
    report = parity(spark,base)
    report.update(unmatched=len(pred)-report["compared"])
    recovery = json.loads((base/"recovery.json").read_text()) if (base/"recovery.json").exists() else {}
    recovery.update(duplicate_predictions=len(pred)-len({p["forecast_id"] for p in pred}),
        duplicate_alerts=len(alerts)-len({r["alert_id"] for r in alerts}),
        duplicate_observations=len(obs)-len({r["event_id"] for r in obs}),
        query_ids=sorted({p["id"] for p in progress if p["name"]=="forecast"}),
        spark_runs=sorted({p["runId"] for p in progress if p["name"]=="forecast"}))
    evaluation = dict(evaluated=len(ev),unmatched=len(pred)-len(ev),
        mae=mean(e["absolute_error"] for e in ev) if ev else None,
        rmse=math.sqrt(mean(e["squared_error"] for e in ev)) if ev else None,
        bias=mean(e["error"] for e in ev) if ev else None,
        alert_results={k:sum(e["alert_result"]==k for e in ev) for k in ["TP","TN","FP","FN"]})
    for name,data in [("streaming_summary",result),("parity_report",report),
                      ("recovery_report",recovery),("evaluation_summary",evaluation)]:
        write(out/(name+".json"),data)
    records(out/"batch_progress.jsonl",progress)
    records(out/"batches.jsonl",batches)
    if report["divergent"] or report["wrong_level"] or report["wrong_alert"]:
        raise ValueError(report)
    return result,report,recovery,evaluation


def figures(out=OUT):
    from src.figures import plt, BLUE,GREEN,RED
    output = out/"figures"
    output.mkdir(parents=True,exist_ok=True)
    rows = [r for r in lines(out/"batches.jsonl") if r["predictions"]]
    for key,title,unit in [("inference_ms","Construction des variables et inférence","Millisecondes"),
                           ("mae","Erreur cumulée après arrivée des cibles","MAE · véhicules / heure")]:
        fig,ax = plt.subplots(figsize=(9,4.6))
        x = [r["batch_id"] for r in rows]
        bars = ax.bar(x,[r[key] or 0 for r in rows],color=GREEN if key=="mae" else BLUE,width=.6)
        ax.bar_label(bars,labels=[f"{r[key]:.1f}" if r[key]!=None else "En attente" for r in rows])
        ax.set_xticks(x)
        ax.set(xlabel="Micro-lot de prévision",ylabel=unit)
        ax.margins(y=.18)
        ax.spines[["right","top"]].set_visible(False)
        ax.set_title("FLOWPULSE   /   REJEU     •     "+title,loc="left",pad=18,color=BLUE,weight="bold")
        fig.tight_layout()
        fig.savefig(output/(key+".png"),dpi=150)
        plt.close(fig)
    groups = [r for r in lines(out/"batch_progress.jsonl") if r["name"]=="sliding"]
    fig,ax = plt.subplots(figsize=(9,4.6))
    for key,color,name in [("numRowsTotal",BLUE,"En état"),("numRowsRemoved",RED,"Retirées")]:
        ax.plot([r["batchId"] for r in groups],[r["stateOperators"][0][key] for r in groups],
                marker="o",color=color,label=name)
    ax.set(xlabel="Micro-lot des fenêtres glissantes",ylabel="Fenêtres")
    ax.set_title("FLOWPULSE   /   REJEU     •     Évolution de l’état Spark",loc="left",color=BLUE,weight="bold")
    ax.legend(frameon=False)
    fig.tight_layout()
    fig.savefig(output/"state.png",dpi=150)
    plt.close(fig)


if __name__=="__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("run")
    name = parser.parse_args().run
    with session("FlowPulse-audit") as spark:
        print(inspect(spark,name))
    figures()
