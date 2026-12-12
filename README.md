# FlowPulse AI

Prévision du trafic et suivi de la congestion sur l’I‑94. Projet Big Data 2, TEK-UP University, 5e année SDIA, sous la direction de Dr Aïcha Ben Jrad.

## Reproduire la phase 1

Depuis la racine sous WSL2, avec Java 17, Python 3.11 et PySpark 3.5.8 dans l’environnement existant décrit par `requirements.txt`, exécuter successivement

```bash
.venv/bin/python -m scripts.download
.venv/bin/python -m src.pipeline
.venv/bin/python -m pytest -q tests
```

Le premier accès demande HTTPS vers UCI. Le pipeline vérifie aussi le téléchargement et réutilise le ZIP local. Si son empreinte diffère, conserver la copie et examiner sa provenance avant toute mise à jour. Les répertoires Parquet Bronze et Silver et les rapports sont remplacés à chaque exécution. Ne pas lancer deux écritures simultanées.

Spark écoute sur la boucle locale par défaut. Pour consulter l’interface depuis Windows en WSL2 NAT privé, lancer dans un nouveau processus

```bash
FLOWPULSE_WSL=1 .venv/bin/python -m src.pipeline
```

Ouvrir l’URL du journal pendant le traitement (port initial 4040). Réserver ce mode à une interface WSL isolée, sans redirection publique. Dans VS Code, choisir le noyau .venv pour [le notebook](notebooks/01_ingestion.ipynb).

## Livrables

- [Méthode et résultats](docs/DATA_ENGINEERING.md) et [rapports Spark](results/data_quality/)
- [Roadmap](docs/PROJECT_PLAN.md) et [traçabilité](docs/REQUIREMENTS_TRACEABILITY.md)
- Source originale de John Hogue, [Metro Interstate Traffic Volume](https://doi.org/10.24432/C5X60B), UCI, [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). Les rapports dérivent de cette source après consolidation et filtrage météo.

## Phases 2 et 3 · EDA et Gold

Avec les Parquet Bronze et Silver déjà produits, lancer depuis la racine dans cet ordre

```bash
.venv/bin/python -m src.gold_pipeline
.venv/bin/python -m src.figures
.venv/bin/python -m scripts.check_gold
.venv/bin/python -m pytest tests -q
.venv/bin/python -m scripts.check_notebooks
```

La première commande remplace les tables Gold et les rapports associés. Les options `--mode eda` et `--mode features` permettent un recalcul partiel. Régénérer les figures après une nouvelle EDA. Les notebooks [02](notebooks/02_eda.ipynb) et [03](notebooks/03_feature_engineering.ipynb) utilisent les sorties locales. Les scripts de contrôle vérifient toutes les cibles et tous les lags, puis exécutent les notebooks sans modifier les fichiers.

- [Résultats EDA et SQL](docs/EDA.md) · [Figures PNG](results/eda/figures/) · [Plans physiques](results/eda/plans.txt)
- [Variables H+1](docs/FEATURE_ENGINEERING.md) · [Protocole ML](docs/ML_DATA_PROTOCOL.md) · [Rapports Gold](results/features/)
- Les tables locales sont sous `data/gold/analytics/`, `data/gold/forecast/split=...` et `data/gold/metadata/`. Elles restent hors Git.
