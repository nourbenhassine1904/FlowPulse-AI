"""Contrats locaux partagés entre le tableau de bord et Spark."""
import hashlib
import json
import math
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
MODEL = ROOT / "models/forecast_champion"
THRESHOLDS = ROOT / "results/congestion/congestion_thresholds.json"
LEVELS = ["LOW", "MODERATE", "HIGH", "CRITICAL"]


def thresholds():
    q = json.loads(THRESHOLDS.read_text())
    values = [q[k] for k in ("p50", "p75", "p90")]
    if (q["source"] != "train.label" or
            not all(type(v) in (int, float) and math.isfinite(v) for v in values)
            or not 0 < values[0] < values[1] < values[2]):
        raise ValueError("Quantiles du train invalides")
    return q


def fingerprint(path=MODEL):
    """Chemins relatifs délimités et condensats binaires de longueur fixe."""
    root = Path(path)
    digest = hashlib.sha256()
    for file in sorted(root.rglob("*")):
        if file.is_file() and file != root / "model_manifest.json" and not file.name.endswith(".crc"):
            digest.update(file.relative_to(root).as_posix().encode() + b"\0")
            digest.update(hashlib.sha256(file.read_bytes()).digest())
    return digest.hexdigest()


def verified_manifest(path=MODEL):
    manifest = json.loads((Path(path) / "model_manifest.json").read_text())
    if manifest.get("model_sha256") != fingerprint(path):
        raise ValueError("Empreinte du champion absente ou divergente")
    return manifest
