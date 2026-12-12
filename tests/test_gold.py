from datetime import datetime, timedelta
import pytest
from pyspark.sql import functions as F
from src.features import build_features, families, with_labels, LAGS
from src.session import session
from src.split import boundaries, assign

START = datetime(2024, 1, 1, 8)


@pytest.fixture(scope="module")
def spark():
    with session("Gold-tests") as s:
        yield s


def history(spark, indices):
    return spark.createDataFrame([
        (START+timedelta(hours=i), i, float(i) if i else None, 0., 0., 10., ["Rain", "Mist"])
        for i in indices], "date_time timestamp_ntz, traffic_volume int, temp_c double, "
        "rain_1h double, snow_1h double, clouds_all double, weather_main array<string>")


@pytest.fixture(scope="module")
def series(spark):
    df = history(spark, range(181))
    features = build_features(df).cache()
    yield df, features
    features.unpersist()


def test_calendar(series):
    r = series[1].orderBy("forecast_origin").first()
    assert (r.hour, r.day_of_week, r.month, r.day_of_month, r.season) == (9, 1, 1, 1, 0)
    assert r.is_rush_hour and not r.is_weekend
    assert r.hour_sin == pytest.approx(2**-.5)
    assert r.month_cos == r.day_cos == 1
    assert r.temp_celsius_missing == r.lag_24h_missing == 1


def test_gap_08_10(spark):
    df = history(spark, [0, 2, 3])
    feats = build_features(df)
    rows = with_labels(feats, df).collect()
    assert len(rows) == 1
    r = rows[0]
    assert r.forecast_origin.hour == 10 and r.target_time.hour == 11 and r.label == 3
    assert r.lag_2h is None and r.lag_3h == 0
    assert r.rolling_count_3h == 2 and r.rolling_mean_3h == 1


def test_windows(series):
    df, feats = series
    r = with_labels(feats, df).orderBy(F.desc("target_time")).first()
    assert all(r[f"lag_{k}h"] == 180-k for k in LAGS)
    assert r.rolling_mean_24h == 167.5 and r.rolling_std_3h == 1
    assert r.rolling_count_24h == 24 and r.rolling_min_24h == 156
    assert r.trend_3h == 1 and r.acceleration == 0
    assert feats.filter("lag_1h=1").first().relative_change is None


def test_future_and_bounded_inference(series):
    df, feats = series
    h = START+timedelta(hours=175)
    future = F.col("date_time") > h
    changed = df.withColumns({c: F.when(future, 9999).otherwise(F.col(c))
                              for c in ["traffic_volume", "temp_c"]})
    bounded = df.filter(F.col("date_time").between(h-timedelta(hours=167), h))
    expected = feats.filter(F.col("forecast_origin") == h).first()
    for source in [changed, bounded]:
        assert build_features(source).filter(F.col("forecast_origin") == h).first() == expected


def test_split_replay_and_gold(series, spark, tmp_path):
    df, feats = series
    limits = boundaries(df)
    assert limits == boundaries(df.repartition(3))
    gold = assign(with_labels(feats, df), limits)
    path = str(tmp_path/"forecast")
    gold.write.partitionBy("split").parquet(path)
    saved = spark.read.parquet(path)
    assert saved.select("target_time").distinct().count() == saved.count() == 180
    rows = saved.groupBy("split").agg(F.min("target_time"), F.max("target_time"),
                                      F.count("*")).orderBy("min(target_time)").collect()
    assert [r[3] for r in rows] == [126, 27, 27]
    assert rows[0][2] < rows[1][1] and rows[1][2] < rows[2][1]
    assert "lag_1h" not in families(saved)["calendar_weather"]
    assert "label" not in families(saved)["enhanced_temporal"]
