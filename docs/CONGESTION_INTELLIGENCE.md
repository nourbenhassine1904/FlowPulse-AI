# Alertes prédictives de charge horaire

## Interprétation et seuils

UCI 492 mesure un débit au compteur ATR 301 vers l’ouest. Aucune vitesse, occupation ou capacité routière ne permet de confirmer une congestion. Un faible volume peut aussi accompagner une circulation bloquée. Les niveaux décrivent le volume relatif au train et ne déterminent ni la saturation physique ni le temps de trajet.

Les quantiles exacts de Spark SQL percentile sont estimés sur les 26 591 labels du train. Les mêmes seuils sont appliqués au volume mesuré à H, au volume prédit à H+1 et, pour évaluer la prévision, au volume réalisé à H+1. La borne basse est incluse. Aucune catégorie ne dépend d’un arrondi d’affichage. Un volume absent ou non fini n’est pas classé.

| Niveau | Véhicules par heure | Alerte prévue |
|---|---|---|
| LOW | moins de 3 334 | Non |
| MODERATE | de 3 334 à moins de 4 928 | Non |
| HIGH | de 4 928 à moins de 5 819 | Oui |
| CRITICAL | dès 5 819 | Oui |

Les [seuils](../results/congestion/congestion_thresholds.json) sont figés avant validation. La colonne rising compare les rangs prédits et courants. Une hausse vers MODERATE n’est pas une alerte et une charge élevée persistante reste signalée. L’identifiant SHA-256 dépend du capteur, du sens, de l’horizon et de l’heure cible locale. Il est stable lors d’un replay de la même heure. alert_time est l’origine logique de la prévision. Les explications et recommandations sont indicatives. Aucune notification externe n’est envoyée.

## Validation et choix

La règle principale de l’expérience est de catégoriser le volume prévu par le champion sélectionné en MAE. Sur les 5 698 cibles de validation, cette règle obtient 89,94 % d’exactitude, un macro F1 de 0,8660 et un rappel critique de 82,02 %. À titre de contrôle, un RandomForestClassifier de 24 arbres et profondeur 8, seed 492 et minimum de 8 observations par nœud, utilise les mêmes entrées et les classes issues des seuils du train. En validation son exactitude vaut 89,17 %, son macro F1 0,8556 et son rappel critique 85,55 %. Il récupère davantage de cas critiques mais son macro F1 est inférieur. Il reste un comparateur de validation. La règle principale garantit un niveau cohérent avec le volume affiché. Il n’y a pas eu de sélection sur test.

## Test final

Les lignes représentent les catégories réelles de volume. Les colonnes représentent les catégories prévues.

| Observé / prévu | LOW | MODERATE | HIGH | CRITICAL |
|---|---:|---:|---:|---:|
| LOW | 2 640 | 36 | 0 | 0 |
| MODERATE | 106 | 1 284 | 119 | 1 |
| HIGH | 0 | 121 | 720 | 66 |
| CRITICAL | 0 | 3 | 92 | 509 |

| Classe | Effectif réel | Effectif prévu | Précision | Rappel | F1 |
|---|---:|---:|---:|---:|---:|
| LOW | 2 676 | 2 746 | 0,9614 | 0,9865 | 0,9738 |
| MODERATE | 1 510 | 1 444 | 0,8892 | 0,8503 | 0,8693 |
| HIGH | 907 | 931 | 0,7734 | 0,7938 | 0,7835 |
| CRITICAL | 604 | 576 | 0,8837 | 0,8427 | 0,8627 |

Sur 5 697 heures, exactitude 90,45 %, rappel moyen des quatre classes 86,84 % et macro F1 0,8723. Des 95 faux négatifs critiques, 92 sont classés HIGH et 3 MODERATE. Parmi 1 507 alertes distinctes, 607 anticipent une hausse. En regroupant HIGH et CRITICAL, 1 387 alertes concernent effectivement un volume élevé, 120 sont de fausses alertes et 124 heures élevées restent sans alerte.

![Exemple de simulation](../results/congestion/figures/alerts.png)

## Consommation des données et prochaine phase

Lire data/gold/predictions à sa racine pour récupérer split. Chaque ligne contient les deux horodatages, lag_1h, label, les références B1 à B4, common, raw_prediction et prediction, error et absolute_error, les niveaux et les attributs d’alerte. Les erreurs et actual_level deviennent calculables seulement après réception de H+1. Les résultats sont sous [results/congestion](../results/congestion/).

Exemple d’inférence dans une session Spark, pour une origine déjà reçue, sans charger les cibles.

```python
import json
from pathlib import Path
from src.inference import load, forecast
from src.congestion import annotate

model, manifest = load()
q = json.loads(Path("results/congestion/congestion_thresholds.json").read_text())
silver = spark.read.parquet("data/silver")
result = forecast(silver, "2017-06-10 14:00:00", model, manifest)
annotate(result, q).select("target_time", "prediction", "predicted_level", "alert_id").show()
```

Pour foreachBatch, charger le modèle et les seuils une fois par version, consolider les observations à l’heure et alimenter la grille avec les 168 positions de H−167 à H. Vérifier que H est complet avant émission. Conserver séparément la tolérance aux retards, les checkpoints et les écritures idempotentes sur alert_id. Comparer le replay aux prédictions batch avant toute mise en service. Un futur flux horodaté en UTC devra distinguer les deux occurrences d’une heure d’automne. Le contrat actuel conserve les libellés locaux du corpus.
