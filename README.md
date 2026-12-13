# FlowPulse AI

Prévision du trafic et suivi de la congestion sur l’I‑94. Projet Big Data 2, TEK-UP University, 5e année SDIA, sous la direction de Dr Aïcha Ben Jrad.

## Observe. Predict. Anticipate.

![Accueil FlowPulse AI](results/application/screenshots/fp-Overview.png)

**Application locale · phase 8** — Sept vues interactives pour explorer les volumes horaires, inspecter une prévision H+1, suivre les alertes et expliquer les performances Spark.

Depuis la racine sous WSL2, avec les artefacts locaux déjà générés, ouvrir deux terminaux. Dans le premier, démarrer l’interface.

```bash
.venv/bin/python -m streamlit run app/main.py
```

Ouvrir [FlowPulse AI dans Chrome](http://localhost:8501). Dans le second terminal, pour une nouvelle démo de 48 observations, exécuter

```bash
.venv/bin/python -m scripts.demo_live
```

Sélectionner la nouvelle démo dans **Live Command Center**. Les vues historiques et les sessions terminées restent accessibles sans moteur actif. Les catégories de charge indiquent un niveau relatif de trafic. Elles ne prouvent pas un ralentissement physique.

[Guide de l’application](docs/APPLICATION.md) · [Déroulé de soutenance](docs/DEMO_GUIDE.md) · [Captures Chrome](results/application/screenshots/) · [Mesures du rejeu](results/application/replay.json)

Une installation neuve nécessite les Parquet, le modèle et les sessions locales des phases précédentes. Les sections suivantes décrivent leur génération. Le lancement de l’application ne régénère aucun de ces artefacts.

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

## Phases 4 et 5 · Prévision H+1 et niveaux de volume

Depuis la racine, avec les artefacts précédents disponibles, exécuter les tâches Spark successivement. Le premier entraînement remplace le champion local. Conserver les résultats d’une expérience avant toute nouvelle campagne. Pour consulter le bilan existant, aucun réentraînement n’est requis.

```bash
.venv/bin/python -m scripts.check_gold
.venv/bin/python -m src.train_models
.venv/bin/python -m src.compare_classifier
.venv/bin/python -m src.final_evaluation
.venv/bin/python -m src.ml_figures
.venv/bin/python -m pytest tests -q
.venv/bin/python -m scripts.check_notebooks
```

- [Prévision et protocole](docs/MACHINE_LEARNING.md) · [Résultats ML](results/ml/) · [Notebook 04](notebooks/04_spark_ml.ipynb)
- [Niveaux de volume et alertes](docs/CONGESTION_INTELLIGENCE.md) · [Évaluation](results/congestion/) · [Notebook 05](notebooks/05_congestion.ipynb)

Le comparateur de classification est facultatif pour la production des alertes et nécessaire pour reproduire le notebook 05. Le test est réservé au bilan final du modèle verrouillé sur validation. Les notebooks 02 à 05 s’exécutent sans réajustement. Les deux tests d’intégration du champion exigent son dossier local. Le pipeline Spark ML et son manifeste sont dans `models/forecast_champion/`. Les prédictions Parquet sont dans `data/gold/predictions/`. Ces deux dossiers sont locaux et doivent être générés lors d’une installation neuve.

## Phase 6 · Rejeu et Structured Streaming

Le [guide de démonstration](docs/DEMO_GUIDE.md) décrit le démarrage interactif en deux terminaux, l’arrêt et la reprise. Pour une démonstration finie avec incident simulé, choisir un identifiant encore inutilisé.

```bash
.venv/bin/python -m src.streaming.demo exemple01
.venv/bin/python -m src.streaming.monitoring exemple01
.venv/bin/python -m scripts.check_notebooks --only 06
.venv/bin/python -m pytest tests -q
```

Le journal signale volontairement INCIDENT_APRES_PUBLICATION. La démonstration redémarre ensuite le flux sur le même checkpoint. [Architecture et résultats](docs/STRUCTURED_STREAMING.md) · [Notebook](notebooks/06_structured_streaming.ipynb) · [Rapports locaux](results/streaming/). Les sessions, modèles, checkpoints et rapports de rejeu sont des artefacts locaux à exclure de la publication. Le contrôle global des notebooks inclut désormais le 06 et nécessite une démonstration auditée.

## Phase 7 · Monitoring et performances Spark

Les [résultats et le contrat de lecture](docs/MONITORING_OPTIMIZATION.md) couvrent 56 cas batch, neuf essais streaming et la charge locale jusqu’à 4 057 500 lignes logiques. Les [douze figures](results/optimization/figures/) et les [plans](results/optimization/plans/) se consultent sans Spark. Les données répliquées servent uniquement à la mesure de charge.

Depuis la racine, vérifier les rapports puis exécuter le [notebook 07](notebooks/07_monitoring_optimization.ipynb) avec Silver disponible.

```bash
.venv/bin/python -m pytest tests/test_optimization.py -q -k campaign
.venv/bin/python -m scripts.check_notebooks --only 07
```

Le [protocole](docs/BENCHMARK_PROTOCOL.md) précise les prérequis et la reproduction. Le [guide de démonstration](docs/DEMO_GUIDE.md) décrit Spark UI et le History Server local. Le tableau de bord reste à développer.
