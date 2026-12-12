from pyspark.sql import functions as F
from src.ml_preprocessing import finite


def references(df):
    a, d, w = [F.when(finite(F.col(c)), F.col(c).cast("double"))
               for c in ("lag_1h", "lag_24h", "lag_168h")]
    # Priorité hebdomadaire, repli sur la dernière mesure connue.
    return df.withColumns(dict(B1=a, B2=F.coalesce(d,a), B3=F.coalesce(w,a),
                               B4=.6*F.coalesce(w,a)+.2*F.coalesce(d,a)+.2*a,
                               common=d.isNotNull() & w.isNotNull(),
                               daily_ok=d.isNotNull(), weekly_ok=w.isNotNull()))


def reconstruct(df, residual):
    raw = F.col("estimate") + (F.col("B4") if residual else F.lit(0.))
    return df.withColumns(dict(raw_prediction=raw, prediction=F.when(raw < 0, 0.).otherwise(raw)))
