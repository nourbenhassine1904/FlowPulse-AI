# FlowPulse AI

**Combien de véhicules passeront au compteur dans une heure ?** FlowPulse AI exploite les relevés de l’I‑94 ouest au Minnesota pour prévoir le volume à H+1, situer la charge par rapport à l’historique et simuler des alertes.

Projet Big Data 2 · TEK-UP University · 5e année SDIA · sous la direction de Dr Aïcha Ben Jrad.

![Accueil de FlowPulse AI](results/application/screenshots/fp-Overview.png)

[Démo guidée](docs/DEMO_GUIDE.md) · [Application](docs/APPLICATION.md) · [Protocole ML](docs/ML_DATA_PROTOCOL.md) · [Livraison](docs/DELIVERY_CHECKLIST.md)

## Résultats au compteur ATR 301

Le test chronologique porte sur **5 697 cibles**. La validation a sélectionné un Random Forest Spark ML de 36 arbres, profondeur maximale 10, sur 67 dimensions. La MAE diminue de **50,15 %** face à la référence hybride B4.

| Prévision H+1 | Résultat | Niveaux de volume | Résultat |
|---|---:|---|---:|
| MAE | 149,92 véh/h | Exactitude | 90,45 % |
| RMSE | 230,07 véh/h | Macro F1 | 87,23 % |
| R² | 0,9865 | Rappel CRITICAL | 84,27 % |
| WAPE | 4,46 % | Seuils P50 / P75 / P90 | 3 334 / 4 928 / 5 819 véh/h |

Les [seuils](results/congestion/congestion_thresholds.json) proviennent des seules cibles d’entraînement. Les bornes basses sont incluses. HIGH et CRITICAL déclenchent une alerte locale. Le volume constitue un indicateur indirect de charge. Sans vitesse ni occupation, un embouteillage physique reste à confirmer.

## Architecture et contrôles

| Étape | Traitement |
|---|---|
| UCI → Bronze | Contrôle SHA-256 de l’archive et ingestion de 48 204 lignes |
| Bronze → Silver | Consolidation des conditions météo simultanées en 40 575 heures observées |
| Silver → Gold | Grille horaire avec trous, Spark SQL, décalages exacts et 37 986 cibles H+1 |
| Spark ML | 26 591 cibles train, 5 698 validation, 5 697 test selon target_time. Ajustements sur train et informations disponibles à H |
| Structured Streaming | Rejeu Silver, historique borné, prévisions et alertes, évaluation différée et fenêtres par temps événementiel |
| Streamlit · Plotly · PyArrow | Lecture locale des rapports, Parquet et lots publiés atomiquement, sans JVM dans l’interface |

Le rejeu de 48 observations produit 48 prévisions, 9 alertes et 45 évaluations différées. Le contrôle hors ligne retrouve **46 origines comparables avec Gold et un écart maximal de 0,0**. Les évaluations différées exigent la réception de la cible dans le flux. La comparaison hors ligne peut aussi retrouver une cible après la fin du rejeu.

La [campagne Spark](docs/MONITORING_OPTIMIZATION.md) compare 56 configurations, 168 mesures après échauffement et 9 essais streaming. La lecture complète Parquet a pris 91,6 ms en médiane contre 263,9 ms en CSV. Les réplications jusqu’à ×100 mesurent une charge logique locale sur quatre cœurs.

## Sept vues interactives

| Explorer | Anticiper |
|---|---|
| ![Traffic Analytics · profils horaires](results/application/screenshots/fp-Traffic.png) | ![AI Forecasting · prévisions et erreurs](results/application/screenshots/fp-AI.png) |
| ![Live Command Center · rejeu historique](results/application/screenshots/fp-Live.png) | ![Congestion et alertes simulées](results/application/screenshots/fp-Congestion.png) |
| ![Spark Performance · coûts et gains](results/application/screenshots/fp-Spark.png) | ![Data Quality et architecture](results/application/screenshots/fp-Data.png) |

## 1. Installation complète depuis les sources

Utiliser un espace de travail neuf sous Ubuntu ou WSL2, sur le système de fichiers Linux. Exécuter les commandes depuis la racine. Installer Java 17 et utiliser Python 3.11 avec venv. Sur une distribution disposant de ces paquets, exécuter

```bash
sudo apt update
sudo apt install openjdk-17-jdk python3.11 python3.11-venv
export JAVA_HOME="$(dirname "$(dirname "$(readlink -f "$(command -v javac)")")")"
java -version
python3.11 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -m pip check
```

Si Python 3.11 est absent des dépôts Ubuntu, avec uv déjà installé, utiliser `uv python install 3.11` puis `uv venv --python 3.11 --seed .venv` à la place de la création par venv. Vérifier que java et javac désignent la version 17. L’environnement fixe notamment PySpark 3.5.8, NumPy 1.26.4 et PyArrow 19.0.1.

**Génération initiale uniquement.** Ces commandes remplacent les couches et les rapports correspondants. Conserver les rapports de référence dans un espace séparé. Le téléchargement HTTPS vérifie l’archive UCI. Lancer les traitements successivement.

```bash
.venv/bin/python -m scripts.download
.venv/bin/python -m src.pipeline
.venv/bin/python -m src.gold_pipeline
.venv/bin/python -m src.figures
.venv/bin/python -m scripts.check_gold
```

En l’absence du champion et de ses sorties associées, exécuter dans cette installation neuve

```bash
.venv/bin/python -m src.train_models
.venv/bin/python -m src.compare_classifier
.venv/bin/python -m src.final_evaluation
.venv/bin/python -m src.ml_figures
```

**Session de référence avant les tests.** Conserver les rapports v1 fournis dans results/optimization. Les checkpoints et sessions ne sont pas distribués. Pour préparer la référence locale manquante, lancer les deux commandes de rejeu et d’audit dans le même terminal. Le scénario teste volontairement un incident après publication. Le message INCIDENT_APRES_PUBLICATION est attendu, puis le programme doit réussir. L’audit actualise results/streaming dans cette copie.

```bash
run="reference_$(cat /proc/sys/kernel/random/uuid)"
.venv/bin/python -m src.streaming.demo "$run" &&
.venv/bin/python -m src.streaming.monitoring "$run"
.venv/bin/python -m scripts.check_release
.venv/bin/python -m scripts.check_notebooks
.venv/bin/python -m pytest tests
```

## 2. Lancement rapide avec les artefacts préparés

Avec l’environnement installé, les rapports, les Parquet et le champion associé, ouvrir deux terminaux. Le premier sert [l’application locale](http://127.0.0.1:8501).

```bash
.venv/bin/python -m scripts.check_release
.venv/bin/python -m streamlit run app/main.py
```

Dans le second, lancer un rejeu historique isolé. Sélectionner la nouvelle démo dans Live Command Center. Le moteur s’arrête après drainage. Streamlit reste consultable jusqu’à Ctrl+C.

```bash
.venv/bin/python -m scripts.demo_live
```

La session auditée est nécessaire à la suite complète et au notebook 06. Elle est facultative pour cette démo. Pour Spark UI, consulter l’adresse imprimée pendant le rejeu et le [guide Windows et History Server](docs/DEMO_GUIDE.md).

## 3. Reproduction scientifique

Contrôler les jointures et relire les expériences sans réentraîner ni relancer les campagnes.

```bash
.venv/bin/python -m scripts.check_gold
.venv/bin/python -m pytest tests/test_optimization.py -q -k campaign
.venv/bin/python -m src.optimization.figures
.venv/bin/python -m scripts.check_notebooks
```

Pour recalculer les expériences ML, suivre la procédure 1 dans une copie indépendante. Pour une nouvelle mesure de performance, suivre le [protocole expérimental](docs/BENCHMARK_PROTOCOL.md) dans une autre copie. Les temps dépendent de la machine. Conserver les échauffements hors classement et confirmer l’équivalence métier.

## Documentation, limites et perspectives

- [Ingestion](docs/DATA_ENGINEERING.md), [exploration](docs/EDA.md), [variables H+1](docs/FEATURE_ENGINEERING.md) et [sept notebooks](notebooks/).
- [Modèles](docs/MACHINE_LEARNING.md), [catégories](docs/CONGESTION_INTELLIGENCE.md), [streaming et reprise](docs/STRUCTURED_STREAMING.md) et [traçabilité](docs/REQUIREMENTS_TRACEABILITY.md).

Le périmètre couvre un compteur et une direction. Les heures manquantes restent absentes. Le rejeu utilise des données historiques. Les pistes suivantes sont la validation sur plusieurs capteurs, la prise en compte de la vitesse et l’étude de la dérive temporelle.

**Source** · John Hogue, [Metro Interstate Traffic Volume, UCI 492](https://doi.org/10.24432/C5X60B), [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). Les données dérivées ont été consolidées par heure, contrôlées pour les anomalies météo et enrichies pour la prévision.
