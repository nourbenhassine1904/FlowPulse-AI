import pandas as pd
import streamlit as st
import plotly.express as px
from app.data_access import read, select, volume_stats, DAYS
from app.components import architecture, metrics, header, date_filter, table
from app.charts import plot, heat, compare


def overview():
    q = read("data_quality/cleaning_summary.json")
    model = read("ml/test_metrics.json")["all"]
    base = read("ml/baseline_metrics.json")["test"]["B4"]["all"]
    load = read("congestion/congestion_metrics.json")["test"]
    st.markdown('''<section class="hero"><div class="eyebrow">Traffic intelligence &nbsp; / &nbsp; Minnesota</div>
    <h1>FlowPulse <span style="color:#4f46e5">AI</span></h1>
    <b>Observe. Predict. Anticipate.</b>
    <p>À quoi ressemblera le trafic dans une heure ? Explorez les comptages de l’I-94 ouest et suivez les alertes de charge du capteur ATR 301.</p>
    <svg viewBox="0 0 460 260" aria-hidden="true"><g fill="none">
    <path d="M-10 280C160 10 235 330 460 18" stroke="#d2e4fc" stroke-width="92"/>
    <path d="M-10 280C160 10 235 330 460 18" stroke="#6366f1" stroke-width="55"/>
    <path d="M-10 280C160 10 235 330 460 18" stroke="white" stroke-width="3" stroke-dasharray="12 10"/>
    <path d="M12 108h75l24-29 27 54 32-105 32 80h90" stroke="#0ea5e9" stroke-width="6" stroke-linejoin="round"/>
    <circle cx="290" cy="108" r="15" fill="#14b8a6" stroke="white" stroke-width="6"/>
    <circle cx="290" cy="108" r="28" stroke="#14b8a6" stroke-width="2"/></g></svg></section>''',unsafe_allow_html=True)
    st.caption(f"UCI 492 · Observations du {q['start']} au {q['end']} · heures civiles locales")
    metrics(("Heures observées",q["silver_rows"]),("MAE test · véh/h",f"{model['mae']:.2f}"),
            ("R² test",f"{model['r2']:.4f}"),("Macro F1",f"{load['macro_f1']:.2%}"))
    st.caption(f"Test chronologique · {model['n']:,} cibles H+1 · Charge estimée au compteur, sans mesure de vitesse.".replace(","," ",1))
    st.subheader("Explorer le trafic de l’I-94")
    for i,(col,title,desc) in enumerate(zip(st.columns(3),["Historique","Prévision H+1","Rejeu en direct"],[
            "Repérez les pointes et les heures absentes dans les séries consolidées.",
            "Le Random Forest réduit la MAE de " + f"{100*(1-model['mae']/base['mae']):.2f}".replace(".",",") + " % face à la référence hybride B4.",
            "Observez les lots publiés, leurs prévisions et les alertes simulées."]),1):
        with col.container(border=True):
            st.markdown("#### "+title)
            st.write(desc)
            st.button("Explorer →",key=f"go{i}",on_click=jump,args=(i,))
    architecture()


def jump(i):
    st.session_state.nav = st.session_state.routes[i]


def traffic():
    header("Traffic Analytics","Volumes horaires observés · une seule ligne par heure, même avec plusieurs conditions météo.")
    data = read("data/silver")
    if data.date_time.duplicated().any():
        raise ValueError("Doublons Silver")
    with st.expander("Filtres de l’historique",expanded=True):
        a,b,c = st.columns(3)
        with a:
            d = date_filter(data,"date_time","history")
            days = st.multiselect("Jours",range(7),format_func=DAYS.__getitem__)
        years = b.multiselect("Années",sorted(data.date_time.dt.year.unique()))
        months = c.multiselect("Mois",range(1,13))
        week = b.selectbox("Type de jour",["Tous","Semaine","Week-end"])
        hours = c.slider("Heures incluses",0,23,(0,23))
        weather = st.multiselect("Météo · au moins une condition",sorted(data.weather_main.explode().dropna().unique()))
    d = select(d,years,months,days,hours,week,weather)
    if d.empty:
        st.info("Aucune heure observée. Complétez les dates ou élargissez vos filtres.")
    else:
        n,avg,med,mx = volume_stats(d)
        metrics(("Observations",n),("Moyenne · véh/h",avg),("Médiane · véh/h",med),("Maximum · véh/h",mx))
        d = d.assign(heure=d.date_time.dt.hour,jour=d.date_time.dt.weekday,mois=d.date_time.dt.month)
        daily = d.set_index("date_time").traffic_volume.resample("D").agg(["mean","count"])
        plot(px.line(daily,x=daily.index,y="mean",hover_data=["count"],markers=len(daily)<60),
             "Volume horaire moyen par jour","Véhicules / h")
        def profile(key,title):
            g = d.groupby(key).traffic_volume.agg(["mean","count"]).reset_index()
            if key=="jour":
                g[key] = g[key].map(DAYS.__getitem__)
            plot(px.bar(g,x=key,y="mean",hover_data=["count"]),title,"Véhicules / h")
        a,b = st.columns(2)
        with a:
            profile("heure","Profil horaire")
            profile("mois","Saisonnalité mensuelle")
            plot(px.histogram(d,x="traffic_volume",nbins=50),"Distribution · véhicules / h","Heures")
        with b:
            profile("jour","Profil hebdomadaire")
            g = d.assign(météo=d.weather_main.map(lambda x: " + ".join(sorted(x)) if x is not None else "Inconnue"))
            g = g.groupby("météo").traffic_volume.agg(["mean","count"]).nlargest(8,"count").reset_index()
            plot(px.bar(g,x="météo",y="mean",hover_data=["count"]),"Conditions les plus fréquentes","Véhicules / h")
            table(d.groupby("heure").traffic_volume.agg(["mean","count"]).nlargest(5,"mean").reset_index())
            st.caption("Cinq heures de pointe selon la moyenne. Les associations météo ne démontrent pas un effet causal.")
        grid = d.pivot_table(index="jour",columns="heure",values="traffic_volume").reindex(index=range(7),columns=range(24))
        grid.index = DAYS
        heat(grid,"Jour × heure · moyenne en véh/h")
    st.subheader("Repères globaux · indépendants des filtres")
    q = read("data_quality/cleaning_summary.json")
    st.write(f"Couverture de {q['hours']/(q['hours']+q['missing_hours']):.2%} · {q['missing_hours']} heures absentes. Les blancs ne représentent pas un trafic nul.".replace(".",",",1).replace("%"," %"))
    g = read("data/gold/analytics/autocorrelation").sort_values("lag")
    plot(px.bar(g,x=g.lag.astype(str),y="r",hover_data=["n"],labels={"x":"Décalage (h)"}),
         "Autocorrélations Spark · train · paires observées","Corrélation")


def forecast():
    m = read("ml/model_manifest.json")
    p = m["config"]["params"]
    header("AI Forecasting",f"Random Forest · {m['champion']} · {p['numTrees']} arbres · profondeur {p['maxDepth']} · {m['dimension']} dimensions après encodage")
    t = read("ml/test_metrics.json")["all"]
    st.subheader("Test final · modèle verrouillé")
    metrics(*[(k,f"{t[k.lower()]:.2f}") for k in ("MAE","RMSE","MedAE")],
            ("R²",f"{t['r2']:.4f}"),("WAPE",f"{t['wape']:.2%}"))
    st.caption("Erreurs en véhicules/h. R² mesure la variance expliquée. Seule la validation a guidé la sélection.")
    data = read("data/gold/predictions")
    split = st.radio("Échantillon à explorer",["test","validation"],horizontal=True)
    d = data[data.split==split].sort_values("target_time")
    d = date_filter(d,"target_time",split,7)
    if d.empty:
        st.info("Aucune cible sur cette période.")
    else:
        compare([(k,d.target_time,d[v]) for k,v in [("Observé","label"),("Prévu","prediction")]],"Volume à l’heure cible")
        row = st.selectbox("Inspecter une cible H+1",d.target_time.astype(str).tolist())
        r = d[d.target_time==pd.Timestamp(row)].iloc[0]
        st.write(f"Origine **{r.forecast_origin}** · H = {r.lag_1h:.0f} véh/h → cible **{row}**")
        metrics(("Observé",r.label),("Prévu",f"{r.prediction:.1f}"),("Erreur signée",f"{r.error:+.1f}"))
        a,b = st.columns(2)
        with a:
            plot(px.scatter(d,x="label",y="prediction",opacity=.55),"Prévu selon le réel","Prévision · véh/h")
            plot(px.bar(d.groupby("hour").absolute_error.mean().reset_index(),x="hour",y="absolute_error"),"MAE par heure","Véh/h")
        with b:
            plot(px.histogram(d,x="error"),"Résidus · prévision − observation","Effectif")
            plot(px.bar(d.groupby("actual_level").absolute_error.mean().reset_index(),x="actual_level",y="absolute_error"),"MAE par charge observée","Véh/h")
    st.subheader("Comparaison sur validation · période complète")
    e = read("ml/experiment_results.csv")
    e = e[e.population=="all"].copy()
    e["Famille"] = e.candidate.map(lambda x:"Calendar + Weather" if x.startswith("A_") else "Enhanced Temporal" if x.startswith("B_") else "Référence")
    score = st.selectbox("Indicateur",["mae","rmse","r2","wape","fit_seconds","inference_seconds"])
    plot(px.bar(e.sort_values(score),x="candidate",y=score,color="Famille",hover_data=["n","fit_seconds","inference_seconds"]),
         "Familles et références · "+score,score,450)
    table(e[["candidate","fit_seconds","inference_seconds","mae","rmse","r2"]])
    f = read("ml/feature_importance.csv").nlargest(15,"weight").sort_values("weight")
    plot(px.bar(f,x="weight",y="variable",orientation="h"),"Variables dominantes du champion",height=520)
