from datetime import datetime
from src.artifacts import thresholds
import pandas as pd
import streamlit as st
import plotly.express as px
from app.charts import plot, heat, compare, RISKS
from app.components import metrics, header, table, date_filter
from app.data_access import read, level, LEVELS
from app.live import sessions, snapshot, windows


def alerts(df):
    if df.empty:
        st.info("Aucune alerte publiée.")
        return
    counts = df.predicted_risk.value_counts()
    st.markdown(f":orange-background[**HIGH · {counts.get('HIGH',0)}**]  :red-background[**CRITICAL · {counts.get('CRITICAL',0)}**]")
    table(df.sort_values("target_time",ascending=False)[["forecast_origin","target_time","predicted_volume","predicted_risk","explanation","recommendation"]])


def live():
    header("Live Command Center","Rejeu historique · un lot devient visible après sa publication atomique. Seules les observations reçues sont affichées.")
    auto = st.toggle("Actualiser toutes les 4 secondes",True)
    st.button("Actualiser maintenant")
    @st.fragment(run_every=4 if auto else None)
    def monitor():
        try:
            show_session()
        except (OSError,ValueError,KeyError,TypeError,AttributeError,IndexError):
            st.warning("Session indisponible ou lot incohérent. Vérifiez les artefacts puis actualisez.")
    monitor()


def show_session():
    paths = sessions()
    if not paths:
        st.info("Aucune session. Lancez .venv/bin/python -m scripts.demo_live dans un autre terminal.")
        return
    lookup = {p.name:p for p in paths}
    default = next((p.name for p in paths if p.name.startswith("demo8_")),paths[0].name)
    def label(k):
        stamp = datetime.fromtimestamp((lookup[k]/"config.json").stat().st_mtime)
        return f"{'Démo FlowPulse' if k.startswith('demo8_') else k} · {stamp:%d/%m/%Y %H:%M:%S}"
    base = lookup[st.selectbox("Session · plus récentes en premier",list(lookup),
                               index=list(lookup).index(default),format_func=label,key="session_live")]
    s = snapshot(base)
    tone = {"Active":"blue","Terminée":"green","Interrompue":"orange","Inactive":"gray"}[s["status"]]
    st.badge("Session " + s["status"].lower(),color=tone)
    engine = "actif" if s["status"] == "Active" else "inactif"
    receipt = "Observations reçues" if s["received"] else "Réception partielle"
    windows_state = "Fenêtres drainées" if s["drained"] else "Drainage non confirmé"
    st.markdown(f"**Moteur {engine}** · {receipt} ({len(s['accepted'])}/{s['expected']}) · {windows_state}")
    st.caption(f"Lecture locale à {datetime.now().astimezone():%H:%M:%S %Z} · Le watermark laisse les fenêtres récentes ouvertes.")
    a,p,m,g = (s[k] for k in ["accepted","predictions","metrics","progress"])
    if m.empty:
        st.info("En attente du premier lot validé.")
        return
    metrics(("Événements",m.inputs.sum()),("Prévisions",len(p)),("Alertes",len(s["alerts"])),
            ("Évaluations",len(s["evaluations"])))
    if not p.empty:
        last = p.iloc[-1]
        change = LEVELS.index(last.predicted_risk)-LEVELS.index(last.observed_risk)
        st.subheader(f"Horloge historique · {last.forecast_origin}")
        st.markdown(f"**{last.observed_risk} → {last.predicted_risk}** · variation {change:+d} niveau(x) · cible {last.target_time}")
        metrics(("Observé · véh/h",last.observed_volume_at_origin),("Prévu H+1 · véh/h",last.predicted_volume),
                ("MAE cumulée",m.mae.iloc[-1]),("RMSE cumulée",m.rmse.iloc[-1]))
        compare([("Observé",a.event_time,a.traffic_volume),("Prévision H+1",p.target_time,p.predicted_volume)],
                "Derniers comptages et prévisions publiées")
    metrics(("Invalides",m.invalid.sum()),("Hors délai",m.late.sum()),("Doublons détectés",m.duplicate.sum()))
    st.subheader("Dernières alertes")
    alerts(s["alerts"].tail(10))
    st.subheader("Évaluations différées")
    if not s["evaluations"].empty:
        plot(px.line(m,x="batch_id",y=["mae","rmse"],markers=True),"Erreurs cumulées par lot","Véh/h")
        table(s["evaluations"].tail(10))
    else:
        st.info("En attente d’une cible observée.")
    st.subheader("Micro-lots et débit")
    st.caption("ingestion_wait_s mesure l’attente avant traitement. callback_ms inclut l’inférence. Le débit Spark est exprimé en lignes/s.")
    table(m.iloc[::-1])
    if not g.empty:
        forecast = g[g["query"]=="forecast"]
        if not forecast.empty:
            metrics(("Débit récent · lignes/s",f"{forecast.rows_s.iloc[-1]:.2f}"),
                    ("Trigger récent · ms",forecast.trigger_ms.iloc[-1]),
                    ("Attente récente · s",f"{m.ingestion_wait_s.iloc[-1]:.2f}" if pd.notna(m.ingestion_wait_s.iloc[-1]) else "—"))
        table(g[g["query"]=="forecast"][["timestamp","batch","trigger_ms","rows_s"]])
        state = g.dropna(subset=["state"])
        if not state.empty:
            plot(px.line(state,x="batch",y="state",color="query",markers=True),"État des fenêtres","Lignes conservées")
            table(state)
    else:
        st.info("Mesures de progression indisponibles.")
    for col,k,label in zip(st.columns(2),["fixed","sliding"],["Fixes · 3 h","Glissantes · 6 h, pas 1 h"]):
        with col:
            st.markdown("#### "+label)
            table(windows(base/k).tail(20))


def congestion():
    header("Congestion & Alerts","Charge relative au volume historique. La vitesse et la densité nécessaires pour confirmer un embouteillage ne sont pas mesurées.")
    t = thresholds()
    bounds = [int(t[k]) for k in ("p50","p75","p90")]
    st.caption("Seuils calculés sur train · borne inférieure incluse · véhicules/h")
    for c,k,lo,hi in zip(st.columns(4),LEVELS,[0]+bounds,bounds+[None]):
        label = f"{lo} – {hi-1}" if hi else f"≥ {lo}"
        c.html(f'<div class="node" style="border-color:{RISKS[k]}"><b>{k}</b><small>{label}</small></div>')
    v = st.slider("Simulateur pédagogique · volume saisi, sans modèle ML",0,10000,5000)
    risk = level(v,t)
    st.info(risk+" · "+dict(LOW="Suivi habituel.",MODERATE="Surveiller la tendance.",HIGH="Anticiper une charge élevée.",CRITICAL="Vérifier les conditions locales avant intervention.")[risk])
    sample = st.radio("Évaluation complète",["test","validation"],horizontal=True)
    r = read("congestion/congestion_metrics.json")[sample]
    metrics(("Accuracy",f"{r['accuracy']:.2%}"),("Balanced accuracy",f"{r['balanced_accuracy']:.2%}"),
            ("Macro F1",f"{r['macro_f1']:.2%}"),("Recall CRITICAL",f"{r['critical_recall']:.2%}"))
    st.write(f"**{r['critical_false_negatives']}** observations critiques classées dans une catégorie inférieure.")
    detail = pd.DataFrame(r["classes"]).T.rename_axis("Niveau").reset_index()
    a,b = st.columns(2)
    with a:
        plot(px.bar(detail,x="Niveau",y="support",color="Niveau",color_discrete_map=RISKS),"Distribution observée","Heures")
    with b:
        heat(pd.DataFrame(r["matrix"],index=r["labels"],columns=r["labels"]),"Réel en ligne · prédit en colonne")
    table(detail)
    st.subheader("Historique des alertes")
    sources = {p.name:p for p in sessions()}
    src = st.selectbox("Source",["Gold · "+sample]+list(sources))
    if src in sources:
        d = snapshot(sources[src])["alerts"]
    else:
        d = read("data/gold/predictions")
        d = d[(d.split==sample)&d.alert].rename(columns={"prediction":"predicted_volume","predicted_level":"predicted_risk"})
    if not d.empty:
        d["target_time"] = pd.to_datetime(d.target_time)
        d = date_filter(d,"target_time","alerts"+src)
        keys = st.multiselect("Niveaux prévus",LEVELS)
        if keys:
            d = d[d.predicted_risk.isin(keys)]
    alerts(d)
