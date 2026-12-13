"""Rejeu fini et isolé avec trois requêtes simultanées."""
import fcntl
import json
from pathlib import Path
from time import monotonic, sleep
from uuid import uuid4
from concurrent.futures import ThreadPoolExecutor
from src.streaming.progression import drained
from src.session import session
from src.streaming.engine import run
from src.streaming.replay import init, replay, root


def simulate(spark, name, done):
    base = root(name)
    deadline = monotonic() + 300
    try:
        while monotonic() < deadline and not done.is_set():
            if {q.name for q in spark.streams.active} == {"forecast","fixed","sliding"}:
                break
            sleep(.5)
        else:
            raise RuntimeError("Trois requêtes requises")
        replay(name, 15)
        while monotonic() < deadline and not done.is_set():
            progress = [json.loads(p.read_text()) for p in (base/"progress").glob("*.json")]
            if drained(progress, 48) and sum(
                    p["numInputRows"] for p in progress if p["name"] == "forecast") == 48:
                return
            sleep(1)
        raise TimeoutError("Rejeu incomplet")
    finally:
        (base/"stop.request").touch()


def main():
    from threading import Event
    name = "demo8_" + uuid4().hex[:12]
    print("Session",name,flush=True)
    done = Event()
    with session("FlowPulse-Demo") as spark:
        init(spark,name,limit=48,size=12)
        print("Spark UI",spark.sparkContext.uiWebUrl,flush=True)
        with ThreadPoolExecutor(1) as pool:
            task = pool.submit(simulate,spark,name,done)
            try:
                run(spark,name,False,1,"2 hours","12 seconds")
            finally:
                done.set()
            task.result()


if __name__ == "__main__":
    folder = Path("data/streaming")
    folder.mkdir(exist_ok=True,parents=True)
    with (folder/"demo8.lock").open("a") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        main()
