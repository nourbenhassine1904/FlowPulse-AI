import pandas as pd
import streamlit as st
import plotly.express as px
from app.components import metrics, header, table, architecture
from app.charts import plot
from app.data_access import read, RESULTS


def performance():
    header("Spark Performance","Campagne locale · médianes après échauffement. La dispersion est décrite par les bornes et l’écart-type.")
    def opt(name):
        return read("optimization/"+name)
    summary = opt("benchmark_summary.json")
    stats = summary["measurements"]
    d = opt("benchmark_results.csv")
    d = d[(d.iteration>0)&(d.status=="ok")]
    s = opt("streaming_benchmark.json")
    storage = opt("storage_comparison.json")
    if (summary["version"]!=1 or not storage["exact_round_trip"] or not s["identical"]
        or d.id.duplicated().any() or not d.groupby("case").iteration.apply(lambda x: sorted(x)==[1,2,3]).all()
        or set(d.case)!={k for k,v in stats.items() if "rows" in v}
        or any(not v["median_ms"]>0 for v in stats.values())):
        st.warning("Comparaison indisponible · contrat v1 incomplet.")
        return
    events = opt("spark_metrics.json")
    counts = pd.DataFrame([events["groups"][k] for k in d.id])
    metrics(("Configurations",d.case.nunique()),("Mesures",len(d)),("Rejeux",len(s["runs"])),("Tâches",counts.tasks.sum()))
    metrics(("Jobs",counts.jobs.sum()),("Stages",counts.stages.sum()),("Spill mémoire · o",counts.spill_memory.sum()),("Spill disque · o",counts.spill_disk.sum()))
    st.subheader("Choix de configuration")
    sizes = pd.DataFrame(storage["bytes"]).median()
    st.write(f"CSV {sizes.csv:,.0f} octets · Parquet Snappy {sizes.parquet:,.0f} octets · économie de {1-sizes.parquet/sizes.csv:.1%}.".replace(","," ").replace(".",",",1).replace("%"," %"))
    comp = opt("optimization_recommendations.json")
    key = st.selectbox("Expérience",list(comp),index=list(comp).index("storage_full"))
    group = comp[key]
    df = pd.DataFrame([dict(cas=k,**{f:stats[k][f] for f in ("median_ms","min_ms","max_ms","sd_ms")},speedup=v,gain_pct=100*(1-1/v))
                       for k,v in group["speedups"].items()])
    plot(px.bar(df,x="cas",y="median_ms",error_y=df.max_ms-df.median_ms,error_y_minus=df.median_ms-df.min_ms),
         "Médiane et étendue · référence "+group["reference"],"ms")
    table(df)
    st.caption("Gain négatif = ralentissement. Conserver Parquet, réutiliser le cache sur plusieurs actions et éviter les petites tâches excessives. AQE regroupe les partitions.")
    changes = [{"variante":k,"référence":comp[g]["reference"],"variation du temps (%)":100*(1/v-1)}
               for g in ("join_strategy","layout") for k,v in comp[g]["speedups"].items() if v!=1]
    st.markdown("#### Jointure et redistribution · surcoûts observés")
    table(pd.DataFrame(changes))
    st.write("Broadcast réduit le shuffle sans accélérer cette jointure. Les partitions originales sont déjà équilibrées.")
    scale = opt("scalability_results.csv").sort_values("rows")
    scale["opération"] = scale.case.str.split("_").str[1]
    scale["source"] = scale.case.map(lambda x:"Silver" if x.endswith("_1") else "Synthétique ×"+x.split("_")[-1])
    y = st.radio("Montée en charge",["median_ms","rows_s"],horizontal=True)
    plot(px.line(scale,x="rows",y=y,color="opération",markers=True,hover_data=["source","sd_ms"]),"Entrées logiques · réplication locale",y)
    st.caption("Les répliques en mémoire ne simulent ni la diversité de plusieurs capteurs ni un cluster multinœud.")
    frame = pd.DataFrame([dict(taille=r["size"],**{k+"_"+field:r[k][field] for k in ("latency_ms","active_rows_s","wall_rows_s") for field in ("median","sd")}) for r in s["summary"]])
    plot(px.bar(frame,x=frame.taille.astype(str),y="latency_ms_median",error_y="latency_ms_sd"),"Publication → résultat par taille de lot","ms")
    table(frame)
    st.caption("Le délai exclut la constitution du lot. Les débits actifs et muraux sont exprimés en prévisions/s.")
    plans = sorted(p.name for p in (RESULTS/"optimization/plans").glob("*.txt"))
    if plans:
        name = st.selectbox("Plan exécuté",plans,index=plans.index("features.txt") if "features.txt" in plans else 0)
        st.caption("SinglePartition concentre la fenêtre chronologique du capteur sur une tâche. AQEShuffleRead coalesced signale un regroupement adaptatif. BroadcastHashJoin diffuse la dimension.")
        st.code(opt("plans/"+name),language="text")
    else:
        st.warning("Plans indisponibles.")
    st.markdown("Après lancement local uniquement · [Spark UI](http://127.0.0.1:4040) · [History Server](http://127.0.0.1:18080). Vérifiez le port affiché dans le terminal.")
    st.code(".venv/bin/python -m src.optimization.ui --seconds 300\n# Après arrêt de la démo\n.venv/bin/python -m src.optimization.history --seconds 300",language="bash")


def quality():
    header("Data Quality & Architecture","Traçabilité du compteur ATR 301 · source UCI 492 · une seule direction et un seul site.")
    q = read("data_quality/cleaning_summary.json")
    splits = pd.DataFrame(read("features/split_summary.json")["splits"]).T
    metrics(("Bronze",q["raw_rows"]),("Silver",q["silver_rows"]),("Cibles H+1",splits.rows.sum()),("Heures absentes",q["missing_hours"]))
    architecture()
    st.subheader("Contrôles de consolidation")
    metrics(("Doublons exacts",q["exact_duplicates"]),("Heures multi-météo",q["multiple_weather"]),
            ("Conflits",q["conflicts"]),("Couverture",f"{q['hours']/(q['hours']+q['missing_hours']):.2%}"))
    st.write("Les conditions simultanées sont regroupées sur une même heure pour éviter de compter plusieurs fois le trafic. Les invalides météo sont signalés et écartés des mesures concernées.")
    anomalies = read("data_quality/anomaly_summary.json")
    table(pd.DataFrame([{"variable":k,"invalides":v["count"],"plage":str(v["valid_range"])} for k,v in anomalies.items() if isinstance(v,dict) and "valid_range" in v]))
    st.subheader("Séparation par heure cible")
    table(splits.rename_axis("population").reset_index())
    st.write("La grille horaire maintient les trous. Sans elle, une ligne précédente pourrait dater de plusieurs heures. Remplacer une absence par zéro créerait une baisse fictive. Les décalages à 1, 24 et 168 h se contrôlent par jointure temporelle exacte.")
    st.write("Le modèle utilise uniquement les informations disponibles à H. Les transformations apprises et les seuils sont ajustés sur train. La validation choisit le modèle avant le test final.")
    st.code(".venv/bin/python -m scripts.check_gold")
    if (RESULTS/"application/validation.json").exists():
        r = read("application/validation.json")
        st.success(f"Dernière validation enregistrée · {r['existing']} tests du moteur et {r['dashboard']} tests du dashboard · {r.get('release',0)} contrôles de livraison.")
    else:
        st.info("Résultat des tests non disponible.")
    st.caption("Spark SQL consolide et agrège. Les fenêtres ordonnées alimentent Spark ML. Les checkpoints et le watermark assurent le suivi du rejeu. Les volumes historiques ne permettent pas de mesurer une vitesse réelle.")
