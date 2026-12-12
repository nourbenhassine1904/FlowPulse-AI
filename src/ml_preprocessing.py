"""Contrat fermé des entrées ML. Les colonnes auxiliaires restent hors vecteur."""
import json
from pathlib import Path

from pyspark.ml import Pipeline
from pyspark.ml.feature import CountVectorizer, Imputer, VectorAssembler
from pyspark.sql import functions as F

from src.features import ALLOW

CATALOG = json.loads(Path("results/features/feature_catalog.json").read_text())


def validate(family, names):
    if len(set(names)) != len(names) or set(names) != set(ALLOW[family]):
        raise ValueError("Variables hors contrat ou manquantes")


def finite(x):
    return x.isNotNull() & ~F.isnan(x) & (F.abs(x) < float("inf"))


def prepare(df, family):
    names = ALLOW[family]
    validate(family, CATALOG["families"][{"A":"calendar_weather","B":"enhanced_temporal"}[family]])
    if any(dict(df.dtypes).get(c) != CATALOG["types"][c] for c in names):
        raise ValueError("Schéma ML incompatible")
    numbers = {c: F.col(c).cast("double") for c in names if c not in ["season", "weather_main"]}
    clean = {"x_"+c: F.when(finite(x), x) for c, x in numbers.items()}
    for c in numbers:
        if c+"_missing" in numbers:
            clean["x_"+c+"_missing"] = (~finite(numbers[c])).cast("double")
    clean.update({f"x_season_{k}": F.col("season").eqNullSafe(k).cast("double") for k in range(4)})
    clean["x_weekday_peak"] = ((F.col("is_weekend")==0) & (F.col("is_rush_hour")==1)).cast("double")
    clean["tokens"] = F.expr("filter(coalesce(weather_main,array()), w -> w is not null and trim(w) <> '')")
    return df.withColumns(clean), [c for c in clean if c.startswith("x_")]


def fit_preprocessor(train, family):
    df, names = prepare(train, family)
    ranges = df.agg(*[F.struct(F.min(c).alias("lo"), F.max(c).alias("hi")).alias(c)
                      for c in names]).first()
    keep = [c for c in names if ranges[c].lo != ranges[c].hi]
    filled = ["filled_"+c for c in keep]
    pipe = Pipeline(stages=[
        Imputer(inputCols=keep, outputCols=filled, strategy="median"),
        CountVectorizer(inputCol="tokens", outputCol="weather_vec", binary=True),
        VectorAssembler(inputCols=filled+["weather_vec"], outputCol="features")
    ]).fit(df)
    axes = [c[2:] for c in keep]+["weather_main="+w for w in pipe.stages[1].vocabulary]
    return pipe, axes, [c[2:] for c in names if c not in keep]
