# Traçabilité

Référence prioritaire, sujet privé « Projet : Prédiction du trafic urbain et détection de la congestion en temps réel », sections 3 à 6 et remise.

| Exigence | Preuve ou composant prévu | État |
|---|---|---|
| §4 et §5 comprendre UCI 492 | scripts/download.py, raw_profile.json, notebook 01 | Réalisé |
| §5 exploration et préparation justifiée | src/traffic.py, docs/DATA_ENGINEERING.md, rapports et tests | Audit et exploration réalisés, voir docs/EDA.md et src/analytics.py |
| §5 prédire le volume, §6 Spark ML | Gold H+1, src/features.py et docs/ML_DATA_PROTOCOL.md | Données prêtes, entraînement et comparaison à faire |
| §5 identifier la congestion | niveaux de volume, validation des limites | Prévu |
| §3 et §5 flux optionnel, §6 Structured Streaming | replay, fenêtres et checkpoints | Prévu en option |
| §5 évaluer, interpréter et proposer des améliorations | mesures hors échantillon et discussion | À faire |
| §6 PySpark et justification des outils complémentaires | src/session.py, Parquet pour les types et la relecture, pytest pour les régressions | Socle réalisé |
| Remise par courriel du code complet exécutable et du rapport détaillé | README, futur rapport sur problème, approche, étapes, décisions, expériences, évaluation et perspectives | En attente |

H+1, les trois couches et le tableau de bord sont des choix du binôme. Le cours de monitoring et son TP guident l’usage du cache, des partitions et d’AQE. Le guide Spark motive la lecture structurée. Les cours ML et streaming et le TP de flux serviront aux étapes ultérieures. Les supports restent hors Git.
