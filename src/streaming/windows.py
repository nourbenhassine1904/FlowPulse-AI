"""Agrégations finales des fichiers acceptés par temps événementiel."""
from src.artifacts import thresholds
from pyspark.sql import functions as F, types as T
from .state import EVENT


def aggregates(spark, source, kind, watermark, max_files, q=None):
    q = q or thresholds()
    events = (spark.readStream.schema(EVENT).option("maxFilesPerTrigger",max_files)
              .option("recursiveFileLookup","true").option("pathGlobFilter","accepted.jsonl")
              .json(str(source)).withColumn("clock",F.col("event_time").cast(T.TimestampType()))
              .withWatermark("clock",watermark))
    win = F.window("clock","3 hours") if kind=="fixed" else F.window("clock","6 hours","1 hour")
    return (events.groupBy(win).agg(F.count("*").alias("observations"),
            F.avg("traffic_volume").alias("mean_volume"),F.max("traffic_volume").alias("max_volume"),
            F.sum((F.col("traffic_volume")>=q["p75"]).cast("int")).alias("high_count"))
            .selectExpr("window.start as start","window.end as end","observations",
                        "mean_volume","max_volume","high_count"))
