"""Charges Spark. Les répliques restent des DataFrames temporaires."""

from pyspark.sql import functions as F

SIZES = (1,10,50,100)


def projection(silver):
    return silver.selectExpr("date_time","traffic_volume","temp_c","rain_1h","snow_1h","clouds_all",
                             "to_json(weather_main) weather_json","to_json(holiday) holiday_json")


def read(spark,path,fmt,schema):
    reader = spark.read.schema(schema)
    if fmt=="csv":
        return reader.options(header=True,mode="FAILFAST",timestampNTZFormat="yyyy-MM-dd HH:mm:ss").csv(str(path))
    return reader.parquet(str(path))


def write(df,path,fmt):
    if fmt=="csv":
        df.write.options(header=True,timestampNTZFormat="yyyy-MM-dd HH:mm:ss").csv(str(path))
    else:
        df.write.option("compression","snappy").parquet(str(path))


def replicate(df, factor):
    if factor not in SIZES:
        raise ValueError("Facteur non autorisé")
    return df.select("date_time","traffic_volume",F.explode(
        F.sequence(F.lit(0),F.lit(factor-1))).alias("sensor_id"))


def aggregate(df):
    return df.groupBy(F.weekday("date_time").alias("day"),F.hour("date_time").alias("hour")).agg(
        F.sum("traffic_volume").alias("volume"),F.count("*").alias("n"))


def digest(df):
    return df.agg(F.count("*").alias("n"),F.sum("traffic_volume").alias("volume"),
                  F.sum(F.xxhash64(*df.columns)).alias("fingerprint"))


def enriched(df):
    return df.selectExpr("traffic_volume","date_time","hour(date_time) h",
        "weekday(date_time) dow","size(weather_main) conditions",
        "round(coalesce(temp_c,0)*1000) temperature").groupBy("h","dow","conditions").agg(
        F.sum("traffic_volume").alias("volume"),F.sum("temperature").alias("temp_sum"),
        F.count("*").alias("n"))


def reuse(df):
    return df.groupBy("dow").agg(F.sum("volume").alias("volume"),F.sum("n").alias("n"),
                                 F.sum("temp_sum").alias("temperature"))


def join(df, broadcast=False):
    # Dimension calendrier des 24 heures, sans doublon de clé.
    dim = df.sparkSession.range(24,numPartitions=2).selectExpr("cast(id as int) h",
        "if(id between 6 and 9 or id between 15 and 18,1,0) peak")
    other = F.broadcast(dim) if broadcast else dim.hint("merge")
    return (df.withColumn("h",F.hour("date_time")).join(other,"h")
            .groupBy("peak").agg(F.sum("traffic_volume").alias("volume"),F.count("*").alias("n")))


def layout(df):
    return df.groupBy(F.spark_partition_id().alias("pid")).agg(
        F.count("*").alias("n"),F.sum("traffic_volume").alias("volume"))


def scale_query(df,op,high_threshold):
    if op=="filter":
        return digest(df.filter(F.col('traffic_volume') >= high_threshold))
    if op=="join":
        return join(df,True)
    return aggregate(df)
