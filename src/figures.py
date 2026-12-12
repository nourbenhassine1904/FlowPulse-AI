"""Rendu uniquement à partir des petits agrégats Spark."""
import json
from datetime import datetime
from pathlib import Path
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

OUT = Path("results/eda")
BLUE, GREEN, RED = "#16395B", "#00847D", "#C45129"
DAYS = ["Lun", "Mar", "Mer", "Jeu", "Ven", "Sam", "Dim"]
FLOW = "Véhicules / heure"


def render():
    d = json.loads((OUT/"eda_summary.json").read_text())
    target = OUT/"figures"
    target.mkdir(exist_ok=True)
    plt.rcParams.update({"axes.spines.top": False, "axes.spines.right": False,
                         "axes.edgecolor": "#C2CFD6", "text.color": BLUE,
                         "axes.labelcolor": BLUE, "font.size": 10})

    def chart(title, ylabel=FLOW, full=False):
        fig, ax = plt.subplots(figsize=(10, 5))
        fig.subplots_adjust(top=.78, bottom=.2, left=.11, right=.96)
        scope = "Corpus entier" if full else "Entraînement  •  jusqu’au "+d["train_end"][:10]
        fig.text(.11, .915, "FLOWPULSE    /    I-94 OUEST     •     "+scope, color=GREEN, weight="bold")
        fig.text(.11, .83, title, fontsize=17, weight="bold")
        ax.set_ylabel(ylabel)
        ax.grid(axis="y", alpha=.22)
        ax.set_axisbelow(True)
        return fig, ax

    def finish(name, note=""):
        fig.text(.11, .035, "UCI 492   •   "+note, fontsize=9)
        fig.savefig(target/(name+".png"), dpi=155)
        plt.close(fig)

    for name, key, title, label in [
            ("histogram", "bin", "Distribution du trafic", "Volume horaire · borne basse"),
            ("weekday", "dow", "Trafic moyen par jour", ""),
            ("temperature", "bin", "Trafic moyen par tranche de 5 °C", "Température · borne basse (°C)"),
            ("weather", "category", "Trafic moyen par catégorie météo", ""),
            ("autocorrelation", "lag", "Autocorrélation du volume", "Décalage exact (h)"),
            ("season", "m", "Saisonnalité du trafic moyen", "Mois")]:
        rows = sorted([r for r in d[name] if r[key] is not None], key=lambda r:r[key])
        y, unit = {"histogram":("n","Heures"), "autocorrelation":("r","Pearson r")}.get(name, ("mean",FLOW))
        fig, ax = chart(title, unit)
        labels = DAYS if name=="weekday" else [str(r[key]) for r in rows]
        bars = ax.bar(labels, [r[y] for r in rows], color=GREEN)
        if y != "n":
            ax.bar_label(bars, labels=[f"{r['n']:,}".replace(",", " ") for r in rows], fontsize=8, padding=3)
            ax.margins(y=.18)
        if name in ("weather","histogram"):
            ax.tick_params(axis="x", labelrotation=35, labelsize=8)
        ax.set_xlabel(label)
        finish(name, {"weather":"Effectifs par classe · catégories non exclusives",
                      "histogram":"Classes de 250 véhicules", "autocorrelation":"Effectifs en paires"}.get(name,"Effectifs en heures"))
    for name, key, title in [("hour", None, "Profil horaire et dispersion"),
                             ("clock","kind","Semaine et week-end · trafic moyen"),
                             ("holiday_profile","marked","Dates signalées comme fériées · trafic moyen")]:
        fig, ax = chart(title)
        for value, color in zip(sorted({r.get(key) for r in d[name]}), [BLUE, RED]):
            rows = sorted([r for r in d[name] if r.get(key)==value], key=lambda r:r["h"])
            x = [r["h"] for r in rows]
            legend = {True:"Date signalée", False:"Autre date", None:"Moyenne"}.get(value, value)
            ax.plot(x,[r["mean"] for r in rows],color=color,marker=".",lw=2,label=legend)
            if not key:
                ax.fill_between(x,[r["quantiles"][0] for r in rows],
                                [r["quantiles"][-1] for r in rows],alpha=.15,label="P10 – P90")
        ax.set_xticks(range(24))
        ax.set_xlabel("Heure locale")
        ax.legend(frameon=False)
        finish(name, "Heures observées uniquement · effectifs détaillés dans eda_summary.json")
    fig, ax = chart("Pluie et neige · trafic moyen", FLOW)
    rows = [r for k in ["rain","snow"] for r in d[k] if r["kind"]]
    bars = ax.bar([r["kind"] for r in rows],[r["mean"] for r in rows],color=[GREEN,GREEN,BLUE,BLUE])
    ax.bar_label(bars, labels=[f"n = {r['n']}" for r in rows])
    ax.margins(y=.15)
    finish("precipitations","Deux comparaisons distinctes · association descriptive")
    for key, title, y in [("month","Évolution mensuelle du trafic moyen","mean"),
                          ("year","Comparaison des moyennes annuelles","mean"),
                          ("coverage","Couverture mensuelle de la grille locale","coverage")]:
        fig, ax = chart(title, FLOW if y=="mean" else "Part observée", True)
        rows = sorted(d["year" if key=="year" else "month"],key=lambda r:r["period"])
        x = [datetime.fromisoformat(r["period"]) for r in rows]
        if key=="year":
            bars = ax.bar([t.year for t in x],[r[y] for r in rows],color=GREEN)
            ax.bar_label(bars, labels=[f"{r['coverage']:.0%}" for r in rows])
            ax.margins(y=.18)
        else:
            ax.plot(x,[r[y] for r in rows],color=BLUE,marker=".",lw=2)
        finish(key, "Périodes extrêmes partielles · couverture indiquée en %" if key=="year" else
               "Périodes extrêmes bornées par les dates de collecte")
    fig, ax = chart("Durées des séquences observées et absentes", "Nombre de séquences", True)
    for present, color in [(True, GREEN),(False, RED)]:
        rows = [r for r in d["lengths"] if r["present"]==present]
        ax.scatter([r["length"] for r in rows],[r["count"] for r in rows],s=20,
                   color=color,alpha=.7,label="Observées" if present else "Absentes")
    ax.set(xscale="log",yscale="log",xlabel="Longueur (heures)")
    ax.legend(frameon=False)
    finish("runs","Échelles logarithmiques")
    for heat in (True, False):
        fig, ax = chart("Trafic moyen par heure et jour" if heat else "Corrélations de Pearson", "")
        ax.grid(False)
        if heat:
            cells = {(r["dow"],r["h"]):r["mean"] for r in d["heat"]}
            matrix = [[cells[i,j] for j in range(24)] for i in range(7)]
            ax.set_yticks(range(7),DAYS)
            ax.set_xticks(range(24))
            ax.set_xlabel("Heure locale")
            image = ax.imshow(matrix,aspect="auto",cmap="viridis")
        else:
            cols = ["traffic_volume","temp_c","rain_1h","snow_1h","clouds_all"]
            labels = ["Trafic","Temp.","Pluie","Neige","Nuages"]
            m = d["correlations"]
            matrix = [[(m.get(x+"|"+y) or m[y+"|"+x])["r"] for y in cols] for x in cols]
            ax.set_xticks(range(5),labels)
            ax.set_yticks(range(5),labels)
            image = ax.imshow(matrix,aspect="auto",cmap="RdBu",vmin=-1,vmax=1)
            for i,row in enumerate(matrix):
                for j,r in enumerate(row):
                    ax.text(j,i,f"{r:.2f}",ha="center",va="center",color="white" if abs(r)>.6 else BLUE)
        fig.colorbar(image,ax=ax)
        finish("heatmap" if heat else "correlations",FLOW if heat else "Observations complètes par paire")


if __name__ == "__main__":
    render()
