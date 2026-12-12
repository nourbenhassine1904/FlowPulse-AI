"""Contre-vérification indépendante par jointures sur les heures Silver."""
from pyspark.sql import functions as F
from src.features import LAGS
from src.session import session


def check(spark):
    gold = spark.read.parquet("data/gold/forecast").cache()
    silver = spark.read.parquet("data/silver").select("date_time", "traffic_volume").cache()
    try:
        expected = silver.selectExpr("date_time + interval 1 hour as target_time").join(
            silver.selectExpr("date_time target_time", "traffic_volume label"), "target_time")
        actual = gold.select("target_time", "label")
        if expected.exceptAll(actual).count() or actual.exceptAll(expected).count():
            raise ValueError("Cibles incohérentes")
        long = gold.select("target_time", F.explode(F.array(*[
            F.struct(F.expr(f"target_time - interval {k} hours").alias("date_time"),
                     F.col(f"lag_{k}h").alias("value")) for k in LAGS])).alias("lag"))
        joined = long.select("lag.*").join(silver, "date_time", "left")
        if joined.filter("not (value <=> traffic_volume)").count():
            raise ValueError("Lag incohérent")
        print("Cibles et lags validés", gold.count(), len(LAGS))
    finally:
        gold.unpersist()
        silver.unpersist()


if __name__ == "__main__":
    with session("Gold-audit") as spark:
        check(spark)
