"""Exécute les notebooks sans modifier les sources ou enregistrer de sorties."""
import argparse
import sys
from pathlib import Path

import nbformat
from nbclient import NotebookClient


parser = argparse.ArgumentParser()
parser.add_argument("--only", choices=["01","02","03","04","05","06","07"])
args = parser.parse_args()
pattern = (args.only or "0[1234567]")+"_*.ipynb"
for path in sorted(Path("notebooks").glob(pattern)):
    book = nbformat.read(path, as_version=4)
    nbformat.validate(book)
    client = NotebookClient(book, timeout=240, kernel_name="python3")
    client.km = client.create_kernel_manager()
    client.km.kernel_spec.argv[0] = sys.executable
    client.execute()
    print(path, "OK", flush=True)
