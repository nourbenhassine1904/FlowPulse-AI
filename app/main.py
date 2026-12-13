"""Point d’entrée Streamlit, sans session Spark."""
import sys
from pathlib import Path
root = str(Path(__file__).resolve().parents[1])
if root not in sys.path:
    sys.path.insert(0,root)
import streamlit as st
from app.components import ASSETS, brand
from app.history import overview, traffic, forecast
from app.operations import live, congestion
from app.system import performance, quality

st.set_page_config(page_title="FlowPulse AI · I-94",page_icon=str(ASSETS/"pulse.svg"),layout="wide")
brand()
pages = {"Overview":overview,"Traffic Analytics":traffic,"AI Forecasting":forecast,
         "Live Command Center":live,"Congestion & Alerts":congestion,
         "Spark Performance":performance,"Data Quality & Architecture":quality}
st.session_state.routes = list(pages)
initial = st.query_params.get("view", "Overview")
if "nav" not in st.session_state and initial in pages:
    st.session_state.nav = initial
route = st.sidebar.radio("Navigation",list(pages),key="nav")
st.sidebar.divider()
st.sidebar.caption("ATR 301  /  I-94 Ouest\n\nMinnesota · États-Unis\n\nTEK-UP University · Big Data 2")
try:
    pages[route]()
except FileNotFoundError as error:
    st.warning(f"Artefact manquant · {Path(error.filename).name if error.filename else 'fichier local'}. Consultez docs/APPLICATION.md.")
except (OSError,ValueError,KeyError,TypeError,ImportError) as error:
    st.error(f"Lecture indisponible · {type(error).__name__}. Vérifiez les schémas et les dépendances locales.")
