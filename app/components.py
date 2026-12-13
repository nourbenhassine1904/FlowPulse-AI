from pathlib import Path
from base64 import b64encode
import pandas as pd
import streamlit as st
from app.data_access import period

ASSETS = Path(__file__).parent/"assets"


def brand():
    st.html("<style>"+(ASSETS/"style.css").read_text()+"</style>")
    logo = b64encode((ASSETS/"pulse.svg").read_bytes()).decode()
    st.sidebar.markdown(f'<div class="brand"><img width="44" src="data:image/svg+xml;base64,{logo}"><div>FlowPulse <span>AI</span></div></div>',unsafe_allow_html=True)
    st.sidebar.caption("Observe. Predict. Anticipate.")


def header(title,description):
    st.html('<div class="eyebrow">I-94 OUEST &nbsp; / &nbsp; ATR 301</div>')
    st.title(title)
    st.write(description)


def metrics(*pairs):
    for col,(label,value) in zip(st.columns(len(pairs)),pairs):
        if pd.isna(value):
            value = "—"
        elif isinstance(value,str):
            value = value.replace(".",",").replace("%"," %")
        elif isinstance(value,float) and not value.is_integer():
            value = f"{value:,.2f}".replace(","," ").replace(".",",")
        else:
            value = f"{value:,.0f}".replace(","," ")
        col.metric(label,value)


def date_filter(frame,key,widget,days=None):
    if frame.empty:
        return frame
    low,high = frame[key].min().date(),frame[key].max().date()
    end = min(high,low+pd.Timedelta(days=days-1)) if days else high
    dates = st.date_input("Période incluse",(low,end),min_value=low,max_value=high,
                          format="DD/MM/YYYY",key=widget)
    return period(frame,key,dates)


def architecture():
    st.subheader("Du compteur à la décision")
    for nodes in [[("Bronze","UCI · données brutes"),("Silver","Heures consolidées"),("Gold","SQL · cibles H+1"),("Spark ML","Random Forest")],
                  [("Silver","Rejeu de fichiers"),("Structured Streaming","Modèle H+1 · fenêtres"),("Alertes","Niveaux estimés"),("FlowPulse AI","Supervision locale")]]:
        st.html('<div class="flow">'+' → '.join(f'<div class="node"><b>{a}</b><small>{b}</small></div>' for a,b in nodes)+'</div>')
    st.caption("Monitoring transversal · Spark UI, historique des événements et rapports de performance → application Streamlit.")


def table(df):
    if df.empty:
        st.info("Aucun résultat disponible pour cette sélection.")
    else:
        labels = {"target_time":"Cible H+1","forecast_origin":"Origine H","predicted_risk":"Niveau prévu",
                  "predicted_volume":"Prévision (véh/h)","timestamp":"Début UTC","rows_s":"Lignes/s",
                  "trigger_ms":"Trigger (ms)","high_count":"HIGH ou plus","mean_volume":"Moyenne (véh/h)"}
        st.dataframe(df,hide_index=True,width="stretch",column_config=labels)
