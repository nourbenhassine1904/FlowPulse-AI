"""Figures de validation et de test sans réentraînement."""
import csv
import json
from datetime import timedelta
import matplotlib.dates as dates
from pyspark.sql import functions as F
from src.figures import plt, BLUE, GREEN, RED
from src.evaluation import ML, RISK
from src.final_evaluation import PREDICTIONS
from src.session import session


def chart(title, unit="", scope="Test", size=(10,5)):
    fig, ax = plt.subplots(figsize=size)
    fig.subplots_adjust(top=.78,bottom=.17,left=.13,right=.96)
    fig.text(.13,.915,"FLOWPULSE    /    I-94 OUEST     •     "+scope,color=GREEN,weight="bold")
    fig.text(.13,.83,title,fontsize=16,weight="bold",color=BLUE)
    ax.spines[["top","right"]].set_visible(False)
    ax.set_ylabel(unit)
    ax.grid(axis="y",alpha=.18)
    ax.set_axisbelow(True)
    return ax


def finish(name, note, folder=ML):
    path = folder/"figures"
    path.mkdir(exist_ok=True,parents=True)
    plt.gcf().text(.13,.035,"UCI 492   •   "+note,fontsize=9,color=BLUE)
    plt.savefig(path/(name+".png"),dpi=155)
    plt.close()


def render(spark):
    df = spark.read.parquet(PREDICTIONS).filter("split='test'")
    sample = df.select("target_time","label","prediction","alert").orderBy("target_time").take(96)
    dots = df.orderBy(F.xxhash64("target_time")).select("label","prediction").take(1200)
    scores = json.loads((ML/"validation_metrics.json").read_text())
    values = {**json.loads((ML/"baseline_metrics.json").read_text())["validation"],**scores}
    for metric in ("mae","rmse","r2","fit_seconds"):
        timing = metric=="fit_seconds"
        data = {k:(r[metric] if timing else r["all"][metric])
                for k,r in (scores if timing else values).items()}
        keys = sorted(data,key=data.get,reverse=metric=="r2")
        ax = chart({"mae":"Erreur absolue moyenne","rmse":"Erreur quadratique moyenne · racine",
                    "r2":"Coefficient de détermination","fit_seconds":"Durée d’ajustement du modèle"}[metric],
                   "", "Entraînement" if timing else "Validation · 5 698 cibles", (11,7))
        ax.figure.subplots_adjust(left=.20)
        bars = ax.barh(keys,[data[k] for k in keys],color=[GREEN if k=="B_RF_tuned" else BLUE for k in keys])
        ax.bar_label(bars,fmt="%.3f" if metric=="r2" else "%.2f",padding=4)
        ax.invert_yaxis()
        ax.margins(x=.15)
        finish(metric,"Secondes hors préparation" if timing else "R² · plus élevé = meilleur" if metric=="r2" else "Véhicules par heure · repli inclus")
    ax = chart("Apport des variables historiques","MAE · véhicules / heure","Validation")
    for off,prefix,color,label in [(-.19,"A",BLUE,"Calendrier et météo"),(.19,"B",GREEN,"Avec historique")]:
        bars = ax.bar([i+off for i in range(4)],[scores[prefix+"_"+algo]["all"]["mae"]
                      for algo in ("LR","DT","RF","GBT")],width=.38,color=color,label=label)
        ax.bar_label(bars,fmt="%.1f")
    ax.set_xticks(range(4),["Linéaire","Arbre","Forêt","GBT"])
    ax.legend(frameon=False)
    finish("families","Hyperparamètres identiques par paire")
    ax = chart("Volume observé et prévision à H+1","Prévision")
    ax.scatter([r.label for r in dots],[r.prediction for r in dots],alpha=.3,s=10,color=GREEN)
    ax.plot([0,7500],[0,7500],ls="--",color=RED)
    ax.set_xlabel("Observation")
    finish("scatter","1 200 cibles par hachage déterministe · diagonale de prévision parfaite")
    for alert in (False,True):
        ax = chart("Alertes de charge élevée" if alert else "Prévision horaire du volume","Véhicules / heure")
        series = {r.target_time:r for r in sample}
        x = [sample[0].target_time+timedelta(hours=i) for i in range(96)]
        for col,color,name in [("label",BLUE,"Observé"),("prediction",GREEN,"Prévu")]:
            ax.plot(x,[series[t][col] if t in series else float("nan") for t in x],lw=1.7,label=name,color=color)
        if alert:
            events = [series[t] for t in x if t in series and series[t].alert]
            ax.scatter([r.target_time for r in events],[r.prediction for r in events],color=RED,s=20,label="Alerte",zorder=5)
            ax.axhline(json.loads((RISK/"congestion_thresholds.json").read_text())["p75"],ls=":",color=RED)
        ax.xaxis.set_major_formatter(dates.DateFormatter("%d/%m %Hh"))
        ax.tick_params(axis="x",labelsize=8)
        ax.legend(loc="lower center",ncol=3,frameon=False)
        ax.set_ylim(bottom=-1300)
        finish("alerts" if alert else "forecast","96 premières heures du test · heures cibles locales",RISK if alert else ML)
    err = json.loads((ML/"error_analysis.json").read_text())
    ax = chart("Distribution des erreurs signées","Effectif")
    ax.bar([r["bin"]+50 for r in err["residuals"]],[r["count"] for r in err["residuals"]],width=95,color=GREEN)
    ax.set_yscale("log")
    finish("residuals","Prévision − observation · classes de 100 véhicules · échelle logarithmique")
    ax = chart("Erreur selon l’heure cible","MAE · véhicules / heure")
    ax.bar(range(24),[r["mae"] for r in err["hour"]],color=BLUE)
    ax.set_xticks(range(24))
    finish("hour","Heure locale · toutes les cibles de test")
    with (ML/"feature_importance.csv").open() as f:
        top = sorted(csv.DictReader(f),key=lambda r:float(r["weight"]))[-10:]
    ax = chart("Variables dominantes du champion","","Entraînement")
    ax.figure.subplots_adjust(left=.24)
    ax.barh([r["variable"] for r in top],[float(r["weight"]) for r in top],color=GREEN)
    finish("importance","Importance par réduction d’impureté · interprétation non causale")
    risk = json.loads((RISK/"congestion_metrics.json").read_text())["test"]
    names = risk["labels"]
    ax = chart("Catégories de volume · matrice de confusion","Observation")
    ax.grid(False)
    ax.imshow(risk["matrix"],aspect="auto",cmap="Blues")
    ax.set_xticks(range(4),names)
    ax.set_yticks(range(4),names)
    for i,row in enumerate(risk["matrix"]):
        for j,n in enumerate(row):
            ax.text(j,i,str(n),ha="center",va="center",color="white" if n>1500 else BLUE)
    finish("confusion","Colonnes = prévisions · lignes = observations",RISK)
    ax = chart("Répartition des niveaux de volume","Heures")
    for off,key,color,title in [(-.18,"support",BLUE,"Observé"),(.18,"predicted",GREEN,"Prévu")]:
        bars = ax.bar([i+off for i in range(4)],[risk["classes"][k][key] for k in names],width=.36,color=color,label=title)
        ax.bar_label(bars)
    ax.set_xticks(range(4),names)
    ax.legend(frameon=False)
    finish("levels","Seuils estimés sur les seules cibles du train",RISK)


if __name__ == "__main__":
    with session("FlowPulse-figures") as spark:
        render(spark)
