# Protocole de prévision H+1

On suppose qu’à l’origine H le volume de l’heure H et sa météo ont été reçus. Si le compteur publie avec retard, reculer les entrées ou décaler la décision. La convention UCI est locale CST sans offset. TIMESTAMP_NTZ préserve les libellés. H+1 désigne le libellé suivant sur la grille locale. Aux changements d’heure, le temps physique peut différer. Voir [l’audit](DATA_ENGINEERING.md).

## Population et frontières

Avant toute analyse de sélection, src/split.py joint les seules dates à leur successeur exact et ordonne les dates cibles. Les rangs supérieurs arrondis de 70 % et 85 % déterminent deux bornes inclusives. Les 40 575 origines donnent 37 986 paires. Il manque 2 588 successeurs internes, un par rupture, et le successeur de la dernière observation dépasse la période. Une longue rupture ne retire qu’une origine observée à son entrée. Aucun filtrage selon la disponibilité des lags.

| Partition | Première cible locale | Dernière cible locale | Cibles | Persistance | J−1 | J−7 | Commun |
|---|---|---|---:|---:|---:|---:|---:|
| train | 2012-10-02 10 h | 2017-06-10 14 h | 26 591 | 26 591 | 25 184 | 24 421 | 23 407 |
| validation | 2017-06-10 15 h | 2018-02-04 11 h | 5 698 | 5 698 | 5 678 | 5 679 | 5 660 |
| test | 2018-02-04 12 h | 2018-09-30 23 h | 5 697 | 5 697 | 5 682 | 5 679 | 5 664 |

La table forecast est partitionnée physiquement par split. Lire le répertoire parent pour récupérer cette colonne. Conserver [ces frontières](../results/features/split_summary.json) pour toutes les expériences sur la version UCI auditée. La vérification initiale refuse une source divergente. Les statistiques de disponibilité sur validation et test servent au suivi de qualité exclusivement.

## Évaluation future

- Rejouer une prévision à la fois. La première origine de validation peut utiliser la dernière mesure du train. Les observations de validation et de test déjà reçues peuvent alimenter l’historique suivant. Aucun réajustement sur ces périodes.
- Ajuster imputation, vocabulaire météo, encodages et éventuelle mise à l’échelle sur train uniquement. Préserver les indicateurs de manque. Comparer les familles sur les mêmes cibles, y compris les historiques incomplets.
- Publier MAE et RMSE sur toutes les cibles pour les modèles et la persistance. Pour la comparaison commune avec les références journalière et hebdomadaire, filtrer simultanément lag_24h et lag_168h non NULL pour toutes les méthodes. Rapporter les dénominateurs. La couverture est distincte d’une performance prédictive.
- Choisir les hyperparamètres via validation chronologique. Verrouiller ensuite les choix avant le test final. La couverture beaucoup plus régulière après 2016 et les saisons différentes des deux périodes limitent la généralisation.
- Lancer scripts/check_gold.py pour comparer les cibles dans les deux sens avec Silver et contrôler par jointure indépendante chaque décalage, NULL compris. tests/test_gold.py vérifie aussi la stabilité lorsque le futur change.
