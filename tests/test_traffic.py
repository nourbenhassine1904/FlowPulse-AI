from datetime import datetime

import pytest
from pyspark.sql import types as T

from scripts.download import download
from src.session import session
from src.traffic import SCHEMA, gaps, hourly, ingest, parse, silver


@pytest.fixture(scope="module")
def spark():
    with session("FlowPulse-tests") as active:
        yield active


@pytest.fixture(scope="module")
def sample(spark):
    def row(hour, volume=123, weather="Clear", temp=273.15):
        return ("None", temp, 0., 0., 0, weather, weather, hour, volume)

    first = "2015-01-01 00:00:00"
    last = "2015-01-01 02:00:00"
    rows = [row(first), row(first), row(first, weather="Mist"),
            row(last, 0, temp=0.)]
    return parse(spark.createDataFrame(rows, SCHEMA))


def test_ingest(spark):
    raw = ingest(spark, download())
    assert raw.schema == SCHEMA and len(raw.columns) == 9
    assert raw.count() == 48204
    assert raw.first().holiday == "None"


def test_timestamp(sample):
    assert isinstance(sample.schema["hour"].dataType, T.TimestampNTZType)
    assert sample.first().hour == datetime(2015, 1, 1)
    assert parse(sample.selectExpr("'invalide' as date_time")).first().hour is None


def test_consolidation(sample):
    first, last = silver(hourly(sample)).orderBy("date_time").collect()
    assert (first.records, first.unique_records, first.weather_count) == (3, 2, 2)
    assert first.weather_main == ["Clear", "Mist"]
    assert (first.traffic_volume, last.traffic_volume) == (123, 0)
    assert first.temp_c == 0.
    assert last.temp_c is None and last.flag_temp == 1


def test_gap(sample):
    assert [r.hour for r in gaps(hourly(sample)).collect()] == [datetime(2015, 1, 1, 1)]


def test_conflict(sample):
    from pyspark.sql import functions as F
    conflicting = sample.union(sample.withColumn("traffic_volume", F.lit(999)))
    assert silver(hourly(conflicting)).filter("traffic_volume is not null").count() == 0


def test_replay_parquet(sample, spark, tmp_path):
    path = str(tmp_path / "silver")
    silver(hourly(sample)).write.parquet(path)
    actual = spark.read.parquet(path).orderBy("date_time").collect()
    expected = silver(hourly(sample.repartition(2))).orderBy("date_time").collect()
    assert actual == expected
