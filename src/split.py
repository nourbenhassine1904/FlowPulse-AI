"""Découpage sur les seules dates de cible admissibles."""
from pyspark.sql import Window, functions as F


def boundaries(silver):
    times = silver.selectExpr("date_time as target_time").join(
        silver.selectExpr("date_time + interval 1 hour as target_time"), "target_time")
    # Rangs discrets sur la liste ordonnée des cibles admissibles.
    ranked = times.withColumn("i", F.row_number().over(Window.orderBy("target_time")))
    n = times.count()
    return ranked.agg(*[
        F.max(F.when(F.col("i") == (n*p + 99)//100, F.col("target_time"))).alias(key)
        for p, key in [(70, "train_end"), (85, "validation_end")]
    ]).first().asDict()


def assign(df, limits):
    t = F.col("target_time")
    return df.withColumn("split", F.when(t <= limits["train_end"], "train")
                         .when(t <= limits["validation_end"], "validation").otherwise("test"))
