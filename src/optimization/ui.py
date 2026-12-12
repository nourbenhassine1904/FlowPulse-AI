"""Démonstration courte de Storage, SQL et stages. Aucune donnée n'est remplacée."""
import argparse
from time import sleep
from urllib.request import ProxyHandler, build_opener
from src.session import session
from .benchmarks import retained
from .workloads import enriched, reuse, join


def demo(seconds):
    if not 0<=seconds<=3600:
        raise ValueError("Durée UI hors limites")
    with session("FlowPulse-Spark-UI") as spark:
        sc = spark.sparkContext
        url = sc.uiWebUrl
        print("Spark UI",url,"application",sc.applicationId,flush=True)
        with build_opener(ProxyHandler({})).open(url+"/api/v1/applications",timeout=10) as reply:
            print("HTTP",reply.status,flush=True)
        df = spark.read.parquet("data/silver")
        with retained(enriched(df),"cache") as cached:
            for name,q in [("Cache initial",reuse(cached)),("Réutilisation",reuse(cached)),
                           ("Jointure triée",join(df)),("Diffusion",join(df,True))]:
                sc.setJobGroup(name,name)
                print(name,q.collect(),flush=True)
            print("Cache actif pendant",seconds,"secondes",flush=True)
            sleep(seconds)


if __name__=="__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--seconds",type=int,default=300)
    demo(parser.parse_args().seconds)
