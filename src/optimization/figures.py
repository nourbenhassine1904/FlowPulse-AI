"""Restitution des seules mesures persistées."""
import json
from statistics import median
from src.figures import plt, BLUE, GREEN, RED
from . import OUT

COLORS = [BLUE,GREEN,RED]


def render():
    output = OUT/"figures"
    output.mkdir(exist_ok=True)
    stats = json.loads((OUT/"benchmark_summary.json").read_text())["measurements"]
    ratios = json.loads((OUT/"optimization_recommendations.json").read_text())
    stream = json.loads((OUT/"streaming_benchmark.json").read_text())["summary"]

    def chart(title,unit,scope="Batch"):
        fig, ax = plt.subplots(figsize=(10,5.3))
        fig.subplots_adjust(left=.13,right=.96,bottom=.20,top=.78)
        fig.text(.13,.92,"FLOWPULSE   /   SPARK LOCAL[4]     •     "+scope,color=GREEN,weight="bold")
        fig.text(.13,.83,title,fontsize=16,color=BLUE,weight="bold")
        ax.spines[["right","top"]].set_visible(False)
        ax.grid(axis="y",alpha=.18)
        ax.set_axisbelow(True)
        ax.set_ylabel(unit)
        return ax

    def finish(name,note="Médianes de trois mesures après échauffement"):
        plt.gcf().text(.13,.045,"UCI 492    •    "+note,fontsize=9,color=BLUE)
        plt.savefig(output/(name+".png"),dpi=155)
        plt.close()

    def bars(name,title,labels,groups,unit="Durée (ms)",scope="Batch"):
        ax = chart(title,unit,scope)
        w = .78/len(groups)
        for i,(group,vals) in enumerate(groups.items()):
            b = ax.bar([x+(i-(len(groups)-1)/2)*w for x in range(len(labels))],vals,
                       width=w,color=COLORS[i],label=group)
            ax.bar_label(b,fmt="%.2f" if max(vals)<20 else "%.1f",padding=3,fontsize=8)
        ax.set_xticks(range(len(labels)),labels)
        ax.margins(y=.27)
        if len(groups)>1:
            ax.legend(ncol=len(groups),loc="upper center",frameon=False)
        finish(name)

    bars("formats","Stockage · temps de lecture et d’écriture",
         ["Écriture","Tous champs","Projection","Filtre","Jour × heure"],
         {f.upper():[stats[k+"_"+f]["median_ms"] for k in ("write","full","project","filter","hourly")]
          for f in ["csv","parquet"]})
    sizes = json.loads((OUT/"storage_comparison.json").read_text())["bytes"]
    bars("sizes","Taille des fichiers de données",["CSV sans compression","Parquet Snappy"],
         {"Données":[median(r[f] for r in sizes)/1024 for f in ("csv","parquet")]},"Kio")
    bars("cache","Coût initial et réutilisation du calcul",["Première action","Trois suivantes","Quatre actions"],
         {label:[stats[f"cache_{mode}_{k}"]["median_ms"] for k in ("0","reuse","total")]
          for mode,label in [("none","Sans cache"),("cache","Cache"),("persist","Persist sérialisé")]})
    parts = [2,4,8,16,32,200]
    ax = chart("Partitions de shuffle · AQE désactivé","Durée (ms)")
    for op,color,label in [("agg",BLUE,"Agrégation"),("join",GREEN,"Jointure triée et agrégation")]:
        group = [stats[f"{op}_{p}"] for p in parts]
        y = [g["median_ms"] for g in group]
        ax.plot(list(map(str,parts)),y,marker="o",color=color,label=label)
        ax.fill_between(range(len(parts)),[g["min_ms"] for g in group],[g["max_ms"] for g in group],
                        alpha=.12,color=color)
    ax.legend(frameon=False)
    ax.set_xlabel("Partitions demandées")
    finish("partitions","Lignes médianes et étendue min–max sur trois essais")
    bars("aqe","AQE · 32 partitions demandées",["Agrégation","Jointure triée et agrégation"],
         {label:[stats[f"aqe_{op}_{i}"]["median_ms"] for op in ["agg","join"]]
          for i,label in enumerate(["Désactivé","Activé"])})
    bars("broadcast","Jointure avec une dimension de 24 heures",["SortMergeJoin","BroadcastHashJoin"],
         {"Durée":[stats[op]["median_ms"] for op in ("merge","broadcast")]})
    for key,name,unit in [("median_ms","scaling","Durée (ms)"),("rows_s","throughput","Millions de lignes / s")]:
        ax = chart("Montée en charge locale · "+("temps" if key=="median_ms" else "débit"),unit,
                   "Répliques en mémoire de calcul")
        for i,(op,label) in enumerate([("aggregate","Agrégation"),("filter","Filtre et empreinte"),("join","Diffusion")]):
            vals = [stats[f"scale_{op}_{n}"][key] for n in (1,10,50,100)]
            ax.plot([.040575,.40575,2.02875,4.0575],[v/(1e6 if key=="rows_s" else 1) for v in vals],
                    marker="o",label=label,color=COLORS[i])
        ax.legend(frameon=False)
        ax.set_xlabel("Millions de lignes logiques")
        finish(name,"Médianes · génération Spark incluse, sans écriture des répliques")
    ax = chart("Variation du temps médian selon la stratégie","Temps économisé (%)")
    picks = [("storage_full","full_parquet"),("cache","cache_cache_total"),("aqe_agg","aqe_agg_1"),
             ("aqe_join","aqe_join_1"),("join_strategy","broadcast"),("layout","layout_repartition")]
    gains = [100*(1-1/ratios[k]["speedups"][v]) for k,v in picks]
    b = ax.bar(["Parquet","Cache","AQE agrég.","AQE joint.","Diffusion","Repartition"],gains,
               color=[GREEN if g>=0 else RED for g in gains])
    ax.axhline(0,color=BLUE,lw=.8)
    ax.bar_label(b,fmt="%+.1f",padding=3)
    ax.margins(y=.22)
    finish("gains","Réf. CSV, sans cache, AQE off (deux cas), tri, entrée inchangée")
    ax = chart("Accélération par rapport à huit partitions", "Temps à huit partitions / temps mesuré")
    for op, color, label in [("agg",BLUE,"Agrégation"),("join",GREEN,"Jointure triée")]:
        values = ratios["partitions_"+op]["speedups"]
        ax.plot(list(map(str,parts)), [values[f"{op}_{n}"] for n in parts],
                marker="o",color=color,label=label)
    ax.axhline(1,color=RED,linestyle="--",lw=1)
    ax.set_xlabel("Partitions de shuffle")
    ax.legend(frameon=False)
    finish("speedup","Rapports des médianes · sous 1, la requête ralentit · AQE désactivé")
    labels = [str(r["size"])+" lignes" for r in stream]
    bars("stream_latency","Délai réel et inférence par taille de lot",labels,
         {title:[r[k]["median"]/1000 for r in stream] for title,k in [
             ("Attente","wait_ms"),("Inférence","inference_ms"),("Publication → fin","latency_ms")]},
         "Secondes","Streaming")
    bars("stream_rate","Débit actif et débit du rejeu",labels,
         {title:[r[k]["median"] for r in stream] for title,k in [
             ("Callbacks actifs","active_rows_s"),("Publication → fin","wall_rows_s")]},
         "Prévisions / s","Streaming")


if __name__=="__main__":
    render()
