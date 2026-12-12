# Prévoir le volume à H+1 avec Spark ML

## Protocole

Le compteur ouest ATR 301 est supposé avoir livré volume et météo de H. Le calendrier de H+1 est déterministe. Les autres entrées sont bornées par H. Le stockage local TIMESTAMP_NTZ conserve les ambiguïtés d’heure civile décrites dans [l’audit](DATA_ENGINEERING.md). Une origine sans volume ne produit aucune prévision. L’évaluation historique exige une cible exacte, absente pour 2 589 origines. Aucune seconde de latence de capteur n’est simulée.

Le [découpage temporel](ML_DATA_PROTOCOL.md) reste inchangé. Entraînement sur 26 591 paires, validation sur 5 698, test sur 5 697. Le script check_gold vérifie indépendamment la cible et les huit lags. Les transformations et les régressions sont ajustées sur train exclusivement. Le classement utilise la MAE sur toutes les cibles de validation. Le meilleur modèle est sauvegardé avant la lecture des scores du test. Aucun réajustement train + validation.

## Contrat de préparation

Les deux listes explicites de src/features.py sont contrôlées contre le catalogue Gold. Les colonnes supplémentaires ne sont jamais assemblées. Ni label, ni date brute, ni identifiant de partition, ni prévision de référence n’entre dans le vecteur. Le label résiduel n’est utilisé que comme cible de son estimateur. Le contrat de type exige les types de Gold. Les indicateurs de manque sont recalculés après contrôle des valeurs finies. Les valeurs numériques manquantes sont remplacées par les médianes du train avec Imputer. Les bornes min et max du train éliminent les entrées constantes ou entièrement nulles. Les exclusions effectives sont snow_1h_missing, clouds_all_missing et, pour B, lag_1h_missing.

Les quatre indicatrices de saison remplacent son code ordinal. weekday_peak combine is_rush_hour et un jour du lundi au vendredi. Cette approximation ne retire pas les fêtes. Les plages de 6–9 et 15–18 h sont préservées. Le vocabulaire de CountVectorizer binaire est appris sur train. Une heure peut activer plusieurs classes météo. Les chaînes vides et les éléments nuls sont filtrés. Les tableaux nuls, vides ou entièrement inconnus donnent un vecteur météo nul. Aucun StandardScaler pour les arbres. LinearRegression utilise la standardisation interne Spark et une pénalisation L2.

- A contient 22 champs initiaux. Après retrait de deux constantes, substitution de la saison, ajout de weekday_peak et expansion de weather_main en 11 composantes, le vecteur a 34 dimensions.
- B contient 56 champs initiaux et perd trois constantes. Le vecteur a 67 dimensions. L’ordre exact du champion figure dans [le manifeste](../results/ml/model_manifest.json) et [les importances](../results/ml/feature_importance.csv). Les axes numériques suivent la liste blanche, puis les saisons 0 à 3, weekday_peak et le vocabulaire météo.

## Références et expériences

B1 utilise le volume à H. B2 et B3 lisent respectivement la cible moins 24 et 168 heures, avec repli sur H. B4 pondère B3 à 60 %, B2 à 20 % et B1 à 20 %. Ce choix fixe privilégie la plus forte corrélation du train à une semaine et réserve un poids à la dynamique récente. Si les deux références manquent, B4 revient à B1. La variante résiduelle apprend label − B4, puis réadditionne B4. Toutes les prévisions finales sont bornées inférieurement à zéro. En validation, 17 corrections sur A_LR réduisent la MAE de 593,21 à 592,92 et une correction touche A_GBT. Aucune correction du champion.

Les arbres utilisent seed 492, maxBins 48 et minInstancesPerNode 8. Les deux familles reçoivent initialement les mêmes hyperparamètres. Seule la meilleure combinaison directe est approfondie. Le GBT résiduel reprend les réglages du GBT direct. Les temps indiquent le fit seul, hors préparation partagée et hors démarrage de la JVM.

| Validation, toutes cibles | Paramètres spécifiques | MAE | RMSE | R² | Fit (s) |
|---|---|---:|---:|---:|---:|
| B1 | H | 586,76 | 818,83 | 0,8262 | — |
| B2 | J−1 | 567,32 | 1 013,90 | 0,7335 | — |
| B3 | J−7 | 345,68 | 654,53 | 0,8889 | — |
| B4 | hybride | 321,57 | 523,69 | 0,9289 | — |
| A_LR | regParam 0,1 et 60 itérations max | 592,92 | 775,94 | 0,8439 | 1,62 |
| A_DT | profondeur 8 | 313,05 | 532,74 | 0,9264 | 2,77 |
| A_RF | 24 arbres, profondeur 8 | 299,19 | 491,46 | 0,9374 | 4,25 |
| A_GBT | 15 itérations, profondeur 5, pas 0,12 | 307,41 | 482,29 | 0,9397 | 4,84 |
| B_LR | mêmes réglages que A_LR | 293,59 | 417,44 | 0,9548 | 0,32 |
| B_DT | profondeur 8 | 204,00 | 302,51 | 0,9763 | 0,83 |
| B_RF | 24 arbres, profondeur 8 | 176,25 | 265,36 | 0,9817 | 2,65 |
| B_GBT | mêmes réglages que A_GBT | 213,64 | 313,14 | 0,9746 | 5,23 |
| B_RF_tuned | 36 arbres, profondeur 10 | **161,43** | **248,07** | **0,9840** | 10,02 |
| B_GBT_residual | mêmes réglages que B_GBT | 207,74 | 314,55 | 0,9744 | 4,94 |

La baisse de MAE de A à B atteint 50,48 % en régression linéaire, 34,84 % pour l’arbre, 41,09 % pour la forêt et 30,50 % pour le GBT. Le GBT résiduel réduit légèrement la MAE du GBT direct mais augmente sa RMSE. La forêt approfondie est championne Spark ML et meilleure solution opérationnelle sur validation. La grille est volontairement limitée, sans exploration additionnelle des perdants. Les réglages effectivement testés figurent dans candidates du manifeste.

![Apport de l’historique](../results/ml/figures/families.png)

## Test après verrouillage

| Approche | MAE avec repli | RMSE | R² | MAE commune |
|---|---:|---:|---:|---:|
| B1 | 592,21 | 818,53 | 0,8297 | 593,86 |
| B2 | 553,46 | 1 024,09 | 0,7334 | 553,88 |
| B3 | 310,88 | 608,37 | 0,9059 | 311,44 |
| B4 | 300,73 | 496,47 | 0,9373 | 301,28 |
| Forêt retenue | 149,92 | 230,07 | 0,9865 | 150,26 |

Les populations opérationnelles couvrent 100 % des cibles. L’intersection sans repli contient 5 660 cibles en validation et 5 664 en test. Les effectifs natifs du test sont de 5 682 pour B2 et 5 679 pour B3. Le gain de MAE opérationnelle atteint 51,77 % sur B3 et 50,15 % sur B4. La médiane absolue vaut 98,79 et le biais signé prévision moins mesure vaut −1,43. Le WAPE de 4,46 % est le rapport des sommes absolues des erreurs et des observations. Il reste défini pour les heures à zéro sauf si tout le dénominateur est nul. Les fichiers JSON stockent les fractions sans multiplication par 100.

La campagne d’entraînement et de sélection a pris 83,38 s dans la session, dont 8,45 et 6,94 s pour préparer A et B. Le [CSV de validation](../results/ml/experiment_results.csv) chronomètre les projections sur vecteurs préparés par une somme matérialisée, commune aux deux lignes de chaque méthode. Le pipeline rechargé demande 3,26 s pour les 5 697 lignes du test avec lecture et préparation. Ces temps locaux fluctuent avec les caches et le démarrage JVM. Ils ne préjugent pas de la latence d’un micro-lot.

## Erreurs et limites

La MAE atteint 213,7 en pointe de semaine contre 130,0 ailleurs. À 16 h elle atteint 253,8. Le biais sur les volumes critiques est de −143,3. Le 21 mai 2018 à 13 h, la prévision de 4 871 dépasse de 2 831 le volume mesuré. La source ne permet pas d’attribuer cet écart à une cause précise.

Le volume à H représente 32,08 % de l’importance par réduction d’impureté, suivi de hour_cos (21,43 %), hour (13,01 %), lag_168h (11,90 %) et lag_24h (7,62 %). Les variables corrélées partagent ces contributions. Le gain de la famille B ne mesure pas séparément l’apport de la météo. La saison et les lacunes diffèrent entre partitions. Une prochaine campagne devrait réserver de nouvelles dates avant de réviser les choix.

Voir les [commandes](../README.md), [erreurs détaillées](../results/ml/error_analysis.json) et [niveaux de charge](CONGESTION_INTELLIGENCE.md).
