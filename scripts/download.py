"""Acquisition vérifiée du jeu de John Hogue."""
import gzip
import hashlib
import io
import json
import urllib.request
import zipfile
from pathlib import Path

RAW = Path("data/raw")
CSV = RAW / "Metro_Interstate_Traffic_Volume.csv"
URL = "https://archive.ics.uci.edu/static/public/492/metro+interstate+traffic+volume.zip"
EXPECTED = "b99aeabcbd6cc86f642da3a79d90883425798f58abd3b3302da2fa19dda73768"


def download():
    RAW.mkdir(parents=True, exist_ok=True)
    archive = RAW / "uci492.zip"
    if archive.exists():
        data = archive.read_bytes()
    else:
        with urllib.request.urlopen(URL, timeout=60) as response:
            data = response.read()
    digest = hashlib.sha256(data).hexdigest()
    if digest != EXPECTED:
        raise ValueError(f"Archive différente de la version auditée : {digest}")
    with zipfile.ZipFile(io.BytesIO(data)) as package:
        content = gzip.decompress(package.read(CSV.name + ".gz"))
    if len(content.splitlines()) != 48205:
        raise ValueError("Nombre de lignes inattendu")
    metadata = dict(source=URL, doi="10.24432/C5X60B", author="John Hogue",
                    license="https://creativecommons.org/licenses/by/4.0/",
                    zip_sha256=digest, csv_sha256=hashlib.sha256(content).hexdigest())
    for path, body in [(archive, data), (CSV, content),
                       (RAW / "metadata.json", json.dumps(metadata, indent=2).encode())]:
        if not path.exists() or path.read_bytes() != body:
            path.write_bytes(body)
    return CSV


if __name__ == "__main__":
    print(download())
