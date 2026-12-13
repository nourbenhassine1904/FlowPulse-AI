"""Contrôle local sans JVM Spark, téléchargement, écriture ou entraînement."""
import json
from importlib.metadata import version
from pathlib import Path
import subprocess
import sys

from src.artifacts import verified_manifest, thresholds


def check():
    if sys.version_info[:2] != (3,11):
        raise RuntimeError("Python 3.11 requis")
    java = subprocess.check_output(["java","-version"],stderr=subprocess.STDOUT,text=True)
    if 'version "17.' not in java:
        raise RuntimeError("Java 17 requis")
    print(java.splitlines()[0], sys.version.split()[0])
    for line in Path("requirements.txt").read_text().splitlines():
        name,expected = line.split("==")
        if version(name) != expected:
            raise RuntimeError(f"Version attendue · {line}")
    manifest = verified_manifest()
    if manifest != json.loads(Path("results/ml/model_manifest.json").read_text()):
        raise ValueError("Les manifestes divergent")
    print("SHA-256",manifest["model_sha256"])
    print("Quantiles", thresholds())
    for folder in ("bronze","silver","gold/forecast","gold/predictions","gold/analytics/autocorrelation"):
        if not any((Path("data")/folder).rglob("*.parquet")):
            raise FileNotFoundError(folder)
    for name in ("features/feature_catalog","features/split_summary","data_quality/cleaning_summary",
                 "ml/test_metrics","congestion/congestion_metrics","optimization/benchmark_summary"):
        json.loads((Path("results")/(name+".json")).read_text())
    print("Artefacts principaux disponibles")
    reference = Path("results/streaming/streaming_summary.json")
    if not reference.exists() or not (Path("data/streaming")/json.loads(reference.read_text())["run"]/"config.json").exists():
        print("Session de référence à générer avant les tests et le notebook 06")
    else:
        print("Session de référence présente")


if __name__ == "__main__":
    check()
