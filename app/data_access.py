"""Lecture locale des rapports statiques. Aucune dépendance à Spark."""
from pathlib import Path
import json
import pandas as pd
import streamlit as st

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "results"
LEVELS = ["LOW", "MODERATE", "HIGH", "CRITICAL"]
DAYS = ["Lun","Mar","Mer","Jeu","Ven","Sam","Dim"]


@st.cache_data(show_spinner=False, max_entries=50)
def _read(path, modified):
    if path.suffix == ".json":
        return json.loads(path.read_text())
    if path.suffix == ".csv":
        return pd.read_csv(path)
    if path.suffix == ".txt":
        return path.read_text()
    return pd.read_parquet(path, engine="pyarrow")


def read(name):
    path = ROOT / name if name.startswith("data/") else RESULTS / name
    return _read(path, path.stat().st_mtime_ns)


def level(value, thresholds):
    return LEVELS[sum(value >= thresholds[k] for k in ("p50","p75","p90"))]


def period(frame, key, dates):
    if len(dates) != 2:
        return frame.iloc[:0]
    return frame[(frame[key] >= pd.Timestamp(dates[0])) &
                 (frame[key] < pd.Timestamp(dates[1]) + pd.Timedelta(days=1))]


def select(frame, years, months, days, hours, week, weather):
    t = frame.date_time.dt
    mask = t.hour.between(*hours)
    for values, col in [(years,t.year),(months,t.month),(days,t.weekday)]:
        if values:
            mask &= col.isin(values)
    if week != "Tous":
        mask &= (t.weekday < 5) == (week == "Semaine")
    if weather:
        mask &= frame.weather_main.map(lambda a: a is not None and bool(set(a) & set(weather)))
    return frame[mask].sort_values("date_time")


def volume_stats(frame):
    v = frame.traffic_volume
    return v.count(), v.mean(), v.median(), v.max()
