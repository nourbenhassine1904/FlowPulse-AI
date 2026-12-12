# Règles du projet

- Respecter le cahier des charges de la professeure et le périmètre convenu pour chaque phase. Préserver les supports privés, les données originales et test_environment.py. Ne jamais publier references/, secrets ou fichiers Zone.Identifier.
- Exécuter Python via .venv/bin/python depuis la racine. Conserver Java 17 et PySpark 3.5.8. Centraliser Spark dans src/session.py et arrêter chaque session. Aucun service public.
- Privilégier DataFrames, Spark SQL et fonctions natives. Réserver Pandas aux petits extraits visuels. Pas de scikit-learn pour les traitements principaux. Pas de Kafka, Docker, Kubernetes, HDFS ou cloud à ce stade.
- Identifiants anglais, explications et commentaires français. Documenter les hypothèses, mesurer les résultats et lancer .venv/bin/python -m pytest tests avant livraison. Ne pas fabriquer de mesures ni de captures.
- Préserver la granularité horaire et les trous. Aucun accès au futur pour les prédicteurs. Séparer chronologiquement entraînement, validation et test. Ajuster imputations et transformations apprises uniquement sur l’entraînement.
- Limiter les conclusions au compteur observé. Le volume fournit un indicateur indirect de congestion. Réserver les données synthétiques aux benchmarks de charge, hors fixtures unitaires.
- Pour H+1, découper sur target_time et conserver les frontières de results/features/split_summary.json. Utiliser src.features.build_features avec les seules observations acquises à H. Contrôler les jointures exactes avec .venv/bin/python -m scripts.check_gold. Ne pas exposer les étiquettes, les identifiants temporels bruts ou split au modèle.
