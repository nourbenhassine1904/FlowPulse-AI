"""Archive académique locale par liste d’inclusion, sans publication."""
import argparse
from pathlib import Path
import re
from zipfile import ZipFile, ZIP_DEFLATED

from src.artifacts import ROOT, verified_manifest


def files(prepared):
    for name in ("README.md","requirements.txt","pytest.ini","test_environment.py",".streamlit/config.toml"):
        yield Path(name)
    for folder in ("src","tests","scripts","app"):
        yield from Path(folder).rglob("*.py")
    for name in ("pulse.svg","style.css"):
        yield Path("app/assets")/name
    yield from Path("docs").glob("*.md")
    yield from Path("notebooks").glob("0[1-7]_*.ipynb")
    for folder in ("data_quality","features","eda","ml","congestion","optimization"):
        for p in (Path("results")/folder).rglob("*"):
            if p.suffix in {".json",".csv",".png",".txt"} and p.name != "plans.local.txt":
                yield p
    yield from Path("results/application/screenshots").glob("fp-*.png")
    for name in ("validation.json","replay.json"):
        yield Path("results/application")/name
    if prepared:
        verified_manifest()
        for p in Path("models/forecast_champion").rglob("*"):
            if p.name.startswith("part-") or p.name in ("_SUCCESS","model_manifest.json"):
                yield p
        for folder in ("bronze","silver","gold"):
            yield from (Path("data")/folder).rglob("part-*.parquet")


def package(output,prepared):
    if output.resolve().is_relative_to(ROOT):
        raise ValueError("Choisir une destination hors du projet")
    paths = sorted(files(prepared))
    for path in paths:
        if (path.resolve() != ROOT/path or not path.is_file()
                or any(x.startswith(".") and x != ".streamlit" for x in path.parts)
                or re.search("secret|credential|zone.identifier|__pycache__",str(path),re.I)):
            raise ValueError(f"Fichier exclu ou absent · {path}")
        if path.suffix in (".txt",".csv",".json",".md",".ipynb",".py",".toml"):
            if re.search(r"/home/(?!private/)[a-zA-Z0-9_.-]+/|/mnt/[a-z]/Users/|(?:demo8|perf|test|live)_[a-f0-9]{12,}|local-\d{11,}|BEGIN [A-Z ]*PRIVATE KEY",path.read_text()):
                raise ValueError(f"Contrôle de confidentialité · {path}")
    with ZipFile(output,"x",compression=ZIP_DEFLATED) as dest:
        for path in paths:
            dest.write(path)
    with ZipFile(output) as archive:
        if archive.testzip() is not None:
            raise ValueError("Archive corrompue")
    print(len(paths),"fichiers ·",output.stat().st_size,"octets")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("output",type=Path)
    parser.add_argument("--prepared",action="store_true")
    args = parser.parse_args()
    package(args.output,args.prepared)
