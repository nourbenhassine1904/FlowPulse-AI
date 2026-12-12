# Plan de travail du binôme

Validation prévue le mercredi 16 décembre 2026. Priorité aux obligations du sujet.

1. **Fondations réalisées** — archive vérifiée, Bronze, audit reproductible et Silver horaire. Critère de passage, une ligne par heure observée et volume conservé.
2. **Exploration et Gold réalisées** — profils Spark SQL, cibles H+1 et contrôles des décalages exacts. Voir EDA.md et ML_DATA_PROTOCOL.md.
3. **Modèles et congestion** — comparer persistance, référence saisonnière et plusieurs régressions Spark ML par MAE et RMSE sur les mêmes heures. Définir sur l’entraînement des niveaux de volume et discuter la validité de cet indicateur.
4. **Extension facultative** — replay ordonné, micro-lots, fenêtres, watermark, reprise sur checkpoint et alertes. Mesurer latence, partitions, shuffle et effet d’AQE dans Spark UI. Prévoir Streamlit et Plotly pour restituer les résultats agrégés.
5. **Remise** — rejouer depuis les sources, vérifier les tests en binôme, joindre code et rapport avec résultats, limites et pistes d’amélioration.
