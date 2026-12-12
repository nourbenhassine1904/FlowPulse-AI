"""Agrégations Silver. Les tables de modélisation sont limitées au train."""
import contextlib
import io
import json
import logging
from pathlib import Path

from pyspark.sql import Window, functions as F
from src.features import grid, LAGS

OUT = Path("results/eda")
METRICS = ["traffic_volume", "temp_c", "rain_1h", "snow_1h", "clouds_all"]
V = "traffic_volume"
STATS = """count(*) n, avg(traffic_volume) mean, median(traffic_volume) median,
stddev_samp(traffic_volume) sd, percentile(traffic_volume,array(0.1,0.25,0.75,0.9)) quantiles"""
QUERIES = {
    "rain_adjusted": """WITH strata AS (
    SELECT weekday(date_time) dow, hour(date_time) h,
    avg(if(rain_1h>0,traffic_volume,null)) wet,
    avg(if(rain_1h=0,traffic_volume,null)) dry,
    count_if(rain_1h>0) n_wet, count_if(rain_1h=0) n_dry
    FROM traffic_train GROUP BY 1,2)
    SELECT count(*) strata, sum(n_wet) n_wet, sum(n_dry) n_dry,
    sum((wet-dry)*n_wet)/sum(n_wet) difference
    FROM strata WHERE n_wet>0 AND n_dry>0""",
    "clock": f"""SELECT case when weekday(date_time)<5 then 'Semaine' else 'Week-end' end kind,
    hour(date_time) h, {STATS} FROM traffic_train GROUP BY 1,2 ORDER BY kind,h""",
    "peaks": """WITH hourly AS (
    SELECT hour(date_time) h, avg(traffic_volume) mean, count(*) n,
    CASE WHEN hour(date_time)<12 THEN 'Matin' ELSE 'Soir' END period
    FROM traffic_train WHERE weekday(date_time)<5 AND
    (hour(date_time) BETWEEN 5 AND 11 OR hour(date_time) BETWEEN 14 AND 20)
    GROUP BY 1,4)
    SELECT *, row_number() OVER (PARTITION BY period ORDER BY mean DESC,h) AS rank
    FROM hourly ORDER BY period,rank""",
    "holiday_dates": """SELECT date(date_time) day, count(*) marked,
    collect_set(hour(date_time)) hours, array_sort(collect_set(holiday)) flags
    FROM traffic_silver WHERE exists(holiday, x -> x <> 'None') GROUP BY 1 ORDER BY 1""",
    "holiday_profile": f"""WITH dates AS (SELECT DISTINCT date(date_time) day
    FROM traffic_train WHERE exists(holiday, x -> x <> 'None'))
    SELECT d.day is not null marked, hour(t.date_time) h, {STATS}
    FROM traffic_train t LEFT JOIN dates d ON date(t.date_time)=d.day
    GROUP BY 1,2 ORDER BY 1,2"""
}


def table(name, df, summary, small=True):
    logging.info("Table %s", name)
    df.write.mode("overwrite").parquet("data/gold/analytics/"+name)
    if small:
        # Relire les petites tables matérialisées évite de recalculer les jointures.
        summary[name] = [r.asDict(True) for r in df.sparkSession.read.parquet(
            "data/gold/analytics/"+name).collect()]


def describe(df):
    return [df.selectExpr(f"'{c}' variable", f"count({c}) n", f"count(*)-count({c}) missing",
                          f"avg({c}) mean", f"median({c}) median", f"stddev({c}) sd",
                          f"min({c}) minimum", f"max({c}) maximum",
                          f"percentile({c},array(0.05,0.25,0.75,0.95)) quantiles"
                          ).first().asDict() for c in METRICS]


def coverage(silver, out):
    timeline = grid(silver.select("date_time", V)).cache()
    try:
        for unit in ("year", "month", "day"):
            df = timeline.groupBy(F.date_trunc(unit, "date_time").cast("timestamp_ntz").alias("period")).agg(
                F.count("*").alias("expected"), F.count(V).alias("n"),
                F.avg(V).alias("mean"), F.stddev(V).alias("sd")
            ).selectExpr("*", "expected-n missing", "n/expected coverage")
            table(unit, df, out, unit != "day")
        # Un changement de présence démarre une séquence.
        w = Window.orderBy("date_time")
        runs = (timeline.withColumn("present", F.col(V).isNotNull())
                .withColumn("change", (~F.col("present").eqNullSafe(F.lag("present").over(w))).cast("int"))
                .withColumn("block", F.sum("change").over(w))
                .groupBy("block", "present").agg(F.min("date_time").alias("start"),
                                                F.max("date_time").alias("end"), F.count("*").alias("length")))
        table("runs", runs, out, False)
        runs = silver.sparkSession.read.parquet("data/gold/analytics/runs")
        table("lengths", runs.groupBy("present", "length").count(), out)
        out["longest_gaps"] = [r.asDict() for r in runs.filter("not present").orderBy(
            F.desc("length"), "start").take(10)]
    finally:
        timeline.unpersist()


def associations(train, out):
    # Décalage de la clé de jointure, même lorsque la série comporte des trous.
    pairs = train.select("date_time", V, F.explode(F.array(*map(F.lit, LAGS))).alias("lag"))
    prior = train.selectExpr("date_time prior_time", "traffic_volume prior_volume")
    pairs = pairs.withColumn("prior_time", F.expr("timestampadd(HOUR,-lag,date_time)")).join(prior, "prior_time")
    table("autocorrelation", pairs.groupBy("lag").agg(F.count("*").alias("n"),
                                                     F.corr(V, "prior_volume").alias("r")), out)
    correlations = {}
    for i, x in enumerate(METRICS):
        for y in METRICS[i:]:
            correlations[x+"|"+y] = F.struct(F.corr(x, y).alias("r"),
                F.count_if(F.col(x).isNotNull() & F.col(y).isNotNull()).alias("n"))
    out["correlations"] = train.agg(*[expr.alias(k) for k, expr in correlations.items()]).first().asDict(True)


def analyze(spark, silver, end):
    OUT.mkdir(parents=True, exist_ok=True)
    silver.createOrReplaceTempView("traffic_silver")
    train = silver.filter(F.col("date_time") <= end).cache()
    train.createOrReplaceTempView("traffic_train")
    out = dict(train_end=end)
    try:
        out["full_stats"] = describe(silver)
        out["train_stats"] = describe(train)
        coverage(silver, out)
        plans = io.StringIO()
        for name, sql in QUERIES.items():
            df = spark.sql(sql)
            with contextlib.redirect_stdout(plans):
                print(name, sql)
                df.explain(mode="formatted")
            table(name, df, out)
        # Éviter de publier les chemins personnels dans les plans physiques.
        public = plans.getvalue().replace(Path.cwd().as_uri(), "<projet>")
        public = public.replace(str(Path.cwd()), "<projet>").replace("file:<projet>", "<projet>")
        (OUT/"plans.txt").write_text("\n".join(line.rstrip() for line in public.rstrip().splitlines())+"\n")
        groups = dict(hour="hour(date_time) h", weekday="weekday(date_time) dow",
                      heat="weekday(date_time) dow, hour(date_time) h",
                      season="month(date_time) m", histogram="floor(traffic_volume/250)*250 bin",
                      temperature="floor(temp_c/5)*5 bin", clouds="floor(clouds_all/20)*20 bin",
                      rain="case when rain_1h=0 then 'Sec' when rain_1h>0 then 'Pluie' end kind",
                      snow="case when snow_1h=0 then 'Sans neige' when snow_1h>0 then 'Neige' end kind",
                      multiple="weather_count>1 multiple")
        for name, key in groups.items():
            table(name, spark.sql(f"SELECT {key}, {STATS} FROM traffic_train GROUP BY "
                                  + ("1,2" if name == "heat" else "1")), out)
        table("weather", spark.sql(f"""SELECT category, {STATS} FROM traffic_train
            LATERAL VIEW explode(weather_main) w AS category GROUP BY category"""), out)
        associations(train, out)
        out["scope"] = dict(full=["full_stats", "year", "month", "day", "runs", "lengths",
                                  "longest_gaps", "holiday_dates"], other="train")
        out["coverage"] = spark.read.parquet("data/gold/analytics/year").selectExpr(
            "sum(n) observed", "sum(expected) expected", "sum(n)/sum(expected) fraction"
        ).first().asDict()
        out["scope"]["full"].append("coverage")
        (OUT/"eda_summary.json").write_text(json.dumps(out, default=str, indent=2)+"\n")
    finally:
        train.unpersist()
