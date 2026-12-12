import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression

os.environ["PYSPARK_PYTHON"] = sys.executable
import subprocess

local_ip = subprocess.check_output(
    ["hostname", "-I"], text=True
).split()[0]

os.environ["SPARK_LOCAL_IP"] = local_ip

spark = (
    SparkSession.builder
    .appName("FlowPulse-AI")
    .master("local[4]")
    .config("spark.driver.memory", "4g")
    .config("spark.driver.host", local_ip)
    .config("spark.driver.bindAddress", local_ip)
    .config("spark.ui.port", "4040")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.ADAPTIVE.enabled", "true")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:
    print("\n========== ENVIRONMENT ==========")
    print("Python:", sys.version)
    print("Spark:", spark.version)
    print("Application ID:", spark.sparkContext.applicationId)
    print("Spark UI:", spark.sparkContext.uiWebUrl)
    print("Master:", spark.sparkContext.master)
    print("Parallelism:", spark.sparkContext.defaultParallelism)

    print("\n========== SPARK DATAFRAMES ==========")

    df = spark.range(100000)

    result = (
        df.withColumn("category", F.col("id") % 5)
        .groupBy("category")
        .count()
        .orderBy("category")
    )

    result.show()

    assert result.count() == 5
    assert result.filter(F.col("count") != 20000).count() == 0

    print("\n========== SPARK SQL ==========")

    df.createOrReplaceTempView("test_data")

    spark.sql(
        "SELECT COUNT(*) AS total FROM test_data"
    ).show()

    print("\n========== PYTHON WORKERS ==========")

    assert spark.sparkContext.parallelize(
        [1, 2, 3, 4]
    ).map(lambda x: x * 2).collect() == [2, 4, 6, 8]

    print("\n========== SPARK ML ==========")

    ml_data = spark.range(100).select(
        F.col("id").cast("double").alias("x"),
        (2.0 * F.col("id") + 3.0).alias("label")
    )

    assembled = VectorAssembler(
        inputCols=["x"],
        outputCol="features"
    ).transform(ml_data)

    model = LinearRegression().fit(assembled)

    print("Coefficient:", model.coefficients)
    print("Intercept:", model.intercept)

    assert abs(float(model.coefficients[0]) - 2) < 0.001
    assert abs(model.intercept - 3) < 0.001

    print("\n========== STRUCTURED STREAMING ==========")

    stream = (
        spark.readStream
        .format("rate")
        .option("rowsPerSecond", 5)
        .load()
    )

    assert stream.isStreaming
    print("Streaming source initialized successfully.")

    print("\n========== SUCCESS ==========")
    print("Spark DataFrames: OK")
    print("Spark SQL: OK")
    print("Python Workers: OK")
    print("Spark ML: OK")
    print("Streaming Source: OK")
    print("FlowPulse AI environment is ready.")

    input("\nPress Enter to stop Spark...")

finally:
    spark.stop()
