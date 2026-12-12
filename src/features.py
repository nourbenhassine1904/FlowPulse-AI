"""Variables calculées à partir du seul historique observé."""
import math
from pyspark.sql import Window, functions as F

LAGS = (1, 2, 3, 6, 12, 24, 48, 168)
WEATHER = ["temp_celsius", "rain_1h", "snow_1h", "clouds_all"]
KEYS = ["forecast_origin", "target_time"]


def grid(df):
    times = df.selectExpr("explode(sequence(min(date_time), max(date_time), "
                          "interval 1 hour)) as date_time")
    return times.join(df, "date_time", "left")


def calendar(df):
    t = F.col("target_time")
    df = df.withColumns(dict(hour=F.hour(t), day_of_week=F.weekday(t)+1,
                             day_of_month=F.dayofmonth(t), month=F.month(t)))
    h, m = F.col("hour"), F.col("month")
    cycle = {}
    for prefix, value, period in [("hour", h, 24), ("day", F.col("day_of_week")-1, 7),
                                  ("month", m-1, 12)]:
        angle = value * (2 * math.pi / period)
        cycle[prefix+"_sin"] = F.sin(angle)
        cycle[prefix+"_cos"] = F.cos(angle)
    return df.withColumns(dict(**cycle, season=(m % 12 / 3).cast("int"),
                               is_weekend=(F.col("day_of_week") >= 6).cast("int"),
                               is_rush_hour=(h.between(6, 9) | h.between(15, 18)).cast("int")))


def build_features(history):
    """Historique Silver unique par heure. Pour H seul, fournir [H-167 h, H]."""
    base = grid(history.selectExpr("date_time", "traffic_volume", "temp_c as temp_celsius",
                                    *WEATHER[1:], "weather_main"))
    # Une partition ordonnée pour cette série unique de 52 551 positions.
    order = Window.orderBy("date_time")
    v = F.col("traffic_volume")
    expressions = {f"lag_{k}h": F.lag(v, k-1).over(order) for k in LAGS}
    for n in (3, 6, 12, 24):
        frame = order.rowsBetween(1-n, 0)
        funcs = {"mean": F.avg, "count": F.count}
        if n in (3, 24):
            funcs["std"] = F.stddev_samp
        if n == 24:
            funcs.update(min=F.min, max=F.max)
        for name, func in funcs.items():
            expressions[f"rolling_{name}_{n}h"] = func(v).over(frame)
    df = (base.withColumns(expressions).filter(v.isNotNull()).drop("traffic_volume")
          .withColumnRenamed("date_time", "forecast_origin")
          .withColumn("target_time", F.expr("forecast_origin + interval 1 hour")))
    missing = {c+"_missing": F.col(c).isNull().cast("int")
               for c in WEATHER + [f"lag_{k}h" for k in LAGS]}
    a, b, c = map(F.col, ("lag_1h", "lag_2h", "lag_3h"))
    df = df.withColumns(dict(**missing, rolling_coverage_24h=F.col("rolling_count_24h")/24,
                             delta=a-b, absolute_change=F.abs(a-b),
                             relative_change=F.when(b > 0, (a-b)/b),
                             trend_3h=(a-c)/2, acceleration=(a-b)-(b-c)))
    return calendar(df)


def with_labels(features, silver):
    labels = silver.selectExpr("date_time as target_time", "traffic_volume as label")
    return features.join(labels, "target_time", "inner")


def families(df):
    full = [c for c in df.columns if c not in KEYS + ["split", "label"]]
    base = [c for c in full if not c.startswith(("lag_", "rolling_")) and
            c not in ("delta", "absolute_change", "relative_change", "trend_3h", "acceleration")]
    return {"calendar_weather": base, "enhanced_temporal": full}
