import logging
import os
import subprocess
import sys
from contextlib import contextmanager
from ipaddress import ip_address

from pyspark.sql import SparkSession


@contextmanager
def session(name="FlowPulse-AI", master="local[4]"):
    host = "127.0.0.1"
    if os.getenv("FLOWPULSE_WSL") == "1":
        host = subprocess.check_output(["hostname", "-I"], text=True).split()[0]
        if not ip_address(host).is_private or ip_address(host).is_unspecified:
            raise ValueError("Adresse privée WSL requise")
    os.environ.update(SPARK_LOCAL_IP=host, PYSPARK_PYTHON=sys.executable)
    spark = (SparkSession.builder.appName(name).master(master)
             .config("spark.driver.memory", "4g")
             .config("spark.driver.host", host)
             .config("spark.driver.bindAddress", host)
             .config("spark.ui.port", "4040")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.timestampType", "TIMESTAMP_NTZ")
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.sql.adaptive.enabled", "true")
             .getOrCreate())
    try:
        spark.sparkContext.setLogLevel("WARN")
        logging.info("Spark UI %s", spark.sparkContext.uiWebUrl)
        yield spark
    except Exception:
        logging.exception("Échec du traitement")
        raise
    finally:
        spark.stop()
