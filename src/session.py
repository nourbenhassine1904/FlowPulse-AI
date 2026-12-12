import logging
import os
import subprocess
import sys
from contextlib import contextmanager
from ipaddress import ip_address

from pyspark.sql import SparkSession


@contextmanager
def session(name="FlowPulse-AI", master="local[4]", *, event_dir=None):
    host = "127.0.0.1"
    if os.getenv("FLOWPULSE_WSL") == "1":
        host = subprocess.check_output(["hostname", "-I"], text=True).split()[0]
        if not ip_address(host).is_private or ip_address(host).is_unspecified:
            raise ValueError("Adresse privée WSL requise")
    os.environ.update(SPARK_LOCAL_IP=host, PYSPARK_PYTHON=sys.executable)
    builder = (SparkSession.builder.appName(name).master(master)
             .config("spark.driver.memory", "4g")
             .config("spark.driver.host", host)
             .config("spark.driver.bindAddress", host)
             .config("spark.ui.port", "4040")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.timestampType", "TIMESTAMP_NTZ")
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.sql.adaptive.enabled", "true"))
    if event_dir is not None:
        event_dir.mkdir(parents=True, exist_ok=True)
        builder = (builder.config("spark.eventLog.enabled", "true")
                   .config("spark.eventLog.compress", "false")
                   .config("spark.eventLog.dir", event_dir.resolve().as_uri()))
    spark = builder.getOrCreate()
    try:
        spark.sparkContext.setLogLevel("WARN")
        logging.info("Spark UI %s", spark.sparkContext.uiWebUrl)
        yield spark
    except Exception:
        logging.exception("Échec du traitement")
        raise
    finally:
        spark.stop()
