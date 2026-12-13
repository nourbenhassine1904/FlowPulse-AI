"""Sélection sur validation uniquement. Ne calcule aucun score test."""
import json
import platform
from time import perf_counter

from pyspark.ml import PipelineModel
from pyspark.ml.regression import (LinearRegression, DecisionTreeRegressor,
                                   RandomForestRegressor, GBTRegressor)
from pyspark.sql import functions as F
from src.baselines import references, reconstruct
from src.evaluation import ML, RISK, baseline_scores, measure, save, write_csv
from src.gold_pipeline import ROOT, REPORT
from src.ml_preprocessing import ALLOW, CATALOG, fit_preprocessor, prepare
from src.session import session

SEED = 492
MODEL = "models/forecast_champion"
ALG = dict(LR=LinearRegression, DT=DecisionTreeRegressor, RF=RandomForestRegressor, GBT=GBTRegressor)
DEFAULT = dict(LR=dict(regParam=.1,maxIter=60), DT=dict(maxDepth=8),
               RF=dict(maxDepth=8,numTrees=24), GBT=dict(maxDepth=5,maxIter=15,stepSize=.12))
TUNED = dict(LR=dict(regParam=1.,maxIter=80), DT=dict(maxDepth=10),
             RF=dict(maxDepth=10,numTrees=36), GBT=dict(maxDepth=6,maxIter=25,stepSize=.1))


def audit(gold):
    splits = json.loads((REPORT/"split_summary.json").read_text())
    coverage = json.loads((REPORT/"baseline_coverage.json").read_text())
    rows = references(gold).groupBy("split").agg(
        F.count("*"), F.min("target_time"), F.max("target_time"), F.countDistinct("target_time"),
        F.count_if("common"), F.count_if(F.expr("target_time != forecast_origin + interval 1 hour")))
    for key,n,start,end,unique,common,errors in rows.collect():
        s = splits["splits"][key]
        if (n,str(start),str(end),unique,common,errors) != (
                s["rows"],s["start"],s["end"],s["rows"],coverage[key]["common"]["n"],0):
            raise ValueError(key)
    return splits


def prepared(frame, family, pipe):
    df = pipe.transform(prepare(frame,family)[0])
    return df.selectExpr("features","label","common","B4","label-B4 as residual").repartition(4).cache()


def run(spark):
    started = perf_counter()
    gold = spark.read.parquet(str(ROOT/"forecast"))
    splits = audit(gold)
    train, val = [references(gold.filter(F.col("split")==s)).cache() for s in ("train","validation")]
    cached = [train,val]
    scores, configs, preps, tables, times = {}, {}, {}, {}, {}
    try:
        q = train.selectExpr("percentile(label,array(0.5,0.75,0.9)) q").first().q
        save("congestion_thresholds",dict(p50=q[0],p75=q[1],p90=q[2],source="train.label",
             convention="Borne basse incluse, borne haute exclue"),RISK)
        total = val.count()
        base = baseline_scores(val,total)
        save("baseline_metrics", {"validation":base})
        print("Références", {k:v["all"]["mae"] for k,v in base.items()},flush=True)
        best = [float("inf"),None,None]

        def experiment(family, algo, params, suffix="", residual=False):
            key = family+"_"+algo+suffix
            tr, va = tables[family]
            kw = dict(params)
            if algo!="LR":
                kw.update(seed=SEED,minInstancesPerNode=8,maxBins=48)
            estimator = ALG[algo](predictionCol="estimate",labelCol="residual" if residual else "label",**kw)
            start = perf_counter()
            model = estimator.fit(tr)
            fit = perf_counter()-start
            result = measure(reconstruct(model.transform(va),residual),total)
            result["fit_seconds"] = fit
            scores[key] = result
            configs[key] = dict(algorithm=algo,family=family,params=kw,residual=residual)
            save("validation_metrics",scores)
            mae = result["all"]["mae"]
            print(key,round(mae,3),round(fit,2),flush=True)
            if mae < best[0]:
                best[:] = [mae,key,model]

        for family in ALLOW:
            start = perf_counter()
            preps[family] = fit_preprocessor(train,family)
            tables[family] = []
            for source in (train,val):
                frame = prepared(source,family,preps[family][0])
                cached.append(frame)
                tables[family].append(frame)
                frame.count()
            times[family] = perf_counter()-start
            print("Préparation",family,times[family],flush=True)
            for algo,params in DEFAULT.items():
                experiment(family,algo,params)
        first = configs[best[1]]
        experiment(first["family"],first["algorithm"],TUNED[first["algorithm"]],"_tuned")
        experiment("B","GBT",DEFAULT["GBT"],"_residual",True)
        _,key,model = best
        cfg = configs[key]
        family = cfg["family"]
        pipe,axes,excluded = preps[family]
        champion = PipelineModel(pipe.stages+[model])
        champion.write().overwrite().save(MODEL)
        imp = model.coefficients if cfg["algorithm"]=="LR" else model.featureImportances
        write_csv(ML/"feature_importance.csv",[dict(index=i,variable=v,weight=float(imp[i]))
                                              for i,v in enumerate(axes)])
        all_scores = {**base,**scores}
        operational = min(all_scores,key=lambda k:all_scores[k]["all"]["mae"])
        manifest = dict(version="1.0",spark=spark.version,python=platform.python_version(),
            java=spark._jvm.java.lang.System.getProperty("java.version"),seed=SEED,champion=key,
            operational=operational,config=cfg,candidates=configs,splits=splits,
            data=json.loads(open("data/raw/metadata.json").read()),dimension=len(axes),axes=axes,
            excluded=excluded,allowlist=ALLOW[family],types={c:CATALOG["types"][c] for c in ALLOW[family]},
            transforms=["src.ml_preprocessing.prepare","Imputer median","CountVectorizer binary",
                        "VectorAssembler",cfg["algorithm"],"src.baselines.reconstruct"],
            fallback="B4=0.6*coalesce(J7,H)+0.2*coalesce(J1,H)+0.2*H",clip="max(0,volume)",
            selection="validation.all.mae",validation=scores[key],preparation_seconds=times)
        from src.inference import predict
        from src.artifacts import fingerprint
        manifest["model_sha256"] = fingerprint(MODEL)
        start = perf_counter()
        scored = predict(val.drop("label"),champion,manifest).select("target_time","prediction").cache()
        cached.append(scored)
        scored.agg(F.sum("prediction")).first()
        manifest["validation_pipeline_seconds"] = perf_counter()-start
        reload = predict(val.drop("label"),PipelineModel.load(MODEL),manifest)
        mismatch = scored.exceptAll(reload.select("target_time","prediction")).count()
        if mismatch:
            raise ValueError("Rechargement divergent")
        manifest.update(reload_mismatch=mismatch,training_job_seconds=perf_counter()-started)
        save("model_manifest",manifest)
        save("model_manifest",manifest,ML.parent.parent/MODEL)
        write_csv(ML/"experiment_results.csv",[
            dict(candidate=k,population=p,fit_seconds=v.get("fit_seconds",0),
                 inference_seconds=v["seconds"],**v[p]) for k,v in all_scores.items()
            for p in ("all","common")])
        print("Verrouillé",key,operational,flush=True)
    finally:
        for df in cached:
            df.unpersist()


if __name__ == "__main__":
    with session("FlowPulse-ML") as spark:
        run(spark)
