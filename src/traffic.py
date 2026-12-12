from pyspark.sql import functions as F, types as T

SCHEMA = T.StructType([
    T.StructField(name, dtype()) for name, dtype in [
        ("holiday", T.StringType), ("temp", T.DoubleType), ("rain_1h", T.DoubleType),
        ("snow_1h", T.DoubleType), ("clouds_all", T.IntegerType),
        ("weather_main", T.StringType), ("weather_description", T.StringType),
        ("date_time", T.StringType), ("traffic_volume", T.IntegerType)]
])
CATEGORIES = ["holiday", "weather_main", "weather_description"]
LIMITS = {"temp": (200, 330), "rain_1h": (0, 300), "snow_1h": (0, 100),
          "clouds_all": (0, 100), "traffic_volume": (0, 10000)}


def ingest(spark, path):
    return (spark.read.schema(SCHEMA).options(header=True, enforceSchema=False,
                                             mode="FAILFAST").csv(str(path)))


def invalid(name):
    return ~F.col(name).between(*LIMITS[name])


def parse(df):
    return df.withColumn("hour", F.expr("try_cast(date_time as timestamp_ntz)"))


def hourly(df):
    # Les tableaux triés conservent les variantes sans dépendre de l'ordre des partitions.
    counts = df.groupBy("hour").count().withColumnRenamed("count", "records")
    return df.distinct().groupBy("hour").agg(
        F.count("*").alias("unique_records"),
        F.countDistinct(F.struct(*SCHEMA.names[1:7])).alias("weather_count"),
        F.sort_array(F.collect_set("traffic_volume")).alias("volumes"),
        *[F.sort_array(F.collect_set(c)).alias(c) for c in CATEGORIES],
        *[F.median(F.when(~invalid(c), F.col(c))).alias(c) for c in list(LIMITS)[:-1]],
        *[F.sum(invalid(c).cast("int")).alias("flag_" + c) for c in LIMITS]).join(counts, "hour")


def silver(groups):
    return (groups.withColumn("temp_c", F.round(F.col("temp") - 273.15, 3))
            .withColumn("traffic_volume", F.when(F.size("volumes") == 1, F.col("volumes")[0]))
            .drop("temp", "volumes").withColumnRenamed("hour", "date_time"))


def gaps(groups):
    grid = groups.selectExpr("explode(sequence(min(hour),max(hour),interval 1 hour)) as hour")
    return grid.join(groups, "hour", "left_anti").orderBy("hour")
