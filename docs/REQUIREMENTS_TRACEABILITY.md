# Traçabilité

Référence prioritaire, sujet privé « Projet : Prédiction du trafic urbain et détection de la congestion en temps réel », sections 3 à 6 et remise.

| Exigence | Preuve ou composant prévu | État |
|---|---|---|
| §4 et §5 comprendre UCI 492 | scripts/download.py, raw_profile.json, notebook 01 | Réalisé |
| §5 exploration et préparation justifiée | src/traffic.py, docs/DATA_ENGINEERING.md, rapports et tests | Audit et exploration réalisés, voir docs/EDA.md et src/analytics.py |
| §5 prédire le volume, §6 Spark ML | src/train_models.py, results/ml et docs/MACHINE_LEARNING.md | Réalisé et évalué |
| §5 identifier la congestion | src/congestion.py et docs/CONGESTION_INTELLIGENCE.md | Indicateur indirect évalué |
| §3 et §5 flux optionnel, §6 Structured Streaming | src/streaming, notebook 06, docs/STRUCTURED_STREAMING.md et tests/test_streaming.py | Rejeu local et reprise testés |
| §5 évaluer, interpréter et proposer des améliorations | src/final_evaluation.py, rapports ML et catégories | Analyse réalisée, à intégrer au rapport final |
| §6 PySpark et justification des outils complémentaires | src/session.py, Parquet pour les types et la relecture, pytest pour les régressions | Socle réalisé |
| §5 et §6 évaluation des performances Spark | src/optimization, notebook 07, tests/test_optimization.py, results/optimization, docs/MONITORING_OPTIMIZATION.md et docs/BENCHMARK_PROTOCOL.md | 56 cas batch, neuf essais streaming, diagnostics UI et historique locaux validés |
| Restitution interactive et démonstration locale | app/, scripts/demo_live.py, docs/APPLICATION.md, tests/test_dashboard.py, results/application/ | Sept pages vérifiées avec AppTest et Chrome. Rejeu simultané des trois requêtes validé. |
| Remise par courriel du code complet exécutable et du rapport détaillé | README, futur rapport sur problème, approche, étapes, décisions, expériences, évaluation et perspectives | En attente |

H+1, les trois couches et le tableau de bord sont des choix du binôme. Le cours de monitoring et son TP guident l’usage du cache, des partitions et d’AQE. Le guide Spark motive la lecture structurée. Les cours ML et streaming et le TP de flux guident les pipelines, les déclencheurs et le contrôle du temps événementiel. Les supports restent hors Git.
