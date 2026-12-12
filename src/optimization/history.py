"""History Server de PySpark, au premier plan et sur boucle locale seulement."""
import argparse
import json
import os
from pathlib import Path
import subprocess
from time import monotonic, sleep
from urllib.request import ProxyHandler, build_opener
from urllib.error import URLError
import pyspark
from . import LOCAL


def history(seconds):
    if not 0<=seconds<=3600:
        raise ValueError("Durée hors limites")
    directory = max(LOCAL.glob("batch_*/events/local-*"),key=lambda f:f.stat().st_mtime).parent
    binary = Path(pyspark.__file__).parent/"bin/spark-class"
    env = dict(os.environ,SPARK_LOCAL_IP="127.0.0.1",SPARK_DAEMON_MEMORY="512m",
               SPARK_HISTORY_OPTS=f"-Dspark.history.fs.logDirectory={directory.resolve().as_uri()} "
               "-Dspark.history.ui.port=18080 -Dspark.port.maxRetries=0 -Dspark.history.fs.update.interval=2s")
    url = "http://127.0.0.1:18080"
    opener = build_opener(ProxyHandler({}))
    with subprocess.Popen([str(binary),"org.apache.spark.deploy.history.HistoryServer"],env=env) as server:
        try:
            deadline = monotonic()+60
            while monotonic()<deadline and server.poll() is None:
                try:
                    with opener.open(url+"/api/v1/applications",timeout=5) as response:
                        apps = json.load(response)
                    if any(a["name"]=="FlowPulse-Performance" for a in apps):
                        print("History Server",url,"FlowPulse-Performance chargée",flush=True)
                        sleep(seconds)
                        return
                except URLError:
                    pass
                sleep(1)
            raise RuntimeError("Historique indisponible")
        finally:
            if server.poll() is None:
                server.terminate()


if __name__=="__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--seconds",type=int,default=300)
    history(p.parse_args().seconds)
