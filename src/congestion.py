"""Niveaux de volume, sans inférence de saturation physique."""
from pyspark.sql import functions as F
from src.ml_preprocessing import finite

LEVELS = ["LOW","MODERATE","HIGH","CRITICAL"]


def level(column, q):
    x = F.col(column)
    return (F.when(~finite(x), F.lit(None).cast("int"))
            .when(x < q["p50"],0).when(x < q["p75"],1).when(x < q["p90"],2).otherwise(3))


def annotate(df, q):
    names = F.array(*map(F.lit, LEVELS))
    now, future = level("lag_1h",q), level("prediction",q)
    df = df.withColumns(dict(current_level=names[now], predicted_level=names[future],
                             rising=future>now, alert=future>=2))
    if "label" in df.columns:
        df = df.withColumn("actual_level", names[level("label",q)])
    return df.withColumns(dict(
        alert_id=F.when(F.col("alert"),
                        F.sha2(F.concat_ws("|",F.lit("ATR301-W-H1"),
                                           F.col("target_time").cast("string")),256)),
        alert_time=F.when(F.col("alert"), F.col("forecast_origin")),
        explanation=F.when(F.col("alert"),F.concat(F.lit("Volume H+1 estimé à "),
            F.round("prediction",1),F.lit(" véhicules, niveau "),F.col("predicted_level"))),
        recommendation=F.when(future==3,"Vérifier vitesse et occupation avant intervention.")
                        .when(future==2,"Surveiller les prochains relevés du compteur.")))


def classification(df):
    counts = {(r.actual_level,r.predicted_level):r["count"] for r in
              df.groupBy("actual_level","predicted_level").count().collect()}
    if any(a not in LEVELS or b not in LEVELS for a,b in counts):
        raise ValueError("Niveau absent ou invalide")
    matrix = [[counts.get((a,b),0) for b in LEVELS] for a in LEVELS]
    classes = {}
    for i,name in enumerate(LEVELS):
        tp = matrix[i][i]
        n = sum(matrix[i])
        predicted = sum(row[i] for row in matrix)
        classes[name] = dict(support=n,predicted=predicted,precision=tp/(predicted or 1),
                             recall=tp/(n or 1),f1=2*tp/((n+predicted) or 1))
    n = sum(map(sum,matrix))
    return dict(labels=LEVELS, matrix=matrix, classes=classes, n=n,
                accuracy=sum(matrix[i][i] for i in range(4))/n,
                balanced_accuracy=sum(c["recall"] for c in classes.values())/4,
                macro_f1=sum(c["f1"] for c in classes.values())/4,
                critical_recall=classes["CRITICAL"]["recall"],
                critical_false_negatives=sum(matrix[3][:3]))
