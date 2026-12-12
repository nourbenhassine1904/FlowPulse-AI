# Variables Gold pour la prévision à un pas

Le fichier [feature_catalog.json](../results/features/feature_catalog.json) donne les noms, types, deux listes de variables et références. La table Parquet forecast contient une ligne par cible admissible. Les deux familles réutilisent les mêmes lignes. Les clés forecast_origin, target_time, split et le volume cible label sont exclus des entrées.

## Construction sans cible

La fonction build_features de src/features.py reçoit une série Silver unique par heure. Elle construit une grille locale TIMESTAMP_NTZ, du premier au dernier libellé présent. Elle laisse les trous à NULL, calcule les fenêtres sur la grille puis ne garde que les origines observées. L’ordre global implique une partition pour la fenêtre d’une série de 52 551 positions. Pour plusieurs capteurs, partitionner par identifiant et construire une grille par capteur.

Pour une inférence à H, fournir les observations de H−167 h à H inclus, vérifier la présence du volume à H puis ne retenir que forecast_origin = H. Aucun label futur n’est requis. La fonction with_labels joint ensuite les volumes par égalité stricte avec target_time = H+1. Les indicateurs de présence de la cible ne figurent jamais dans les variables.

## Calendar + Weather · 22 variables

- Calendrier de la cible. hour de 0 à 23, day_of_week de lundi 1 à dimanche 7, day_of_month, month, is_weekend et season. Les saisons météorologiques de l’hémisphère nord ont trois mois chacune, hiver 0 dès décembre, printemps 1 dès mars, été 2 dès juin et automne 3 dès septembre.
- is_rush_hour vaut 1 de 6 à 9 h et de 15 à 18 h incluses. Ces plages larges de déplacements usuels englobent les pics du train. Le drapeau reste horaire, is_weekend permet une interaction.
- hour_sin/cos, day_sin/cos et month_sin/cos représentent les cycles 24, 7 et 12 avec phase zéro à minuit, lundi et janvier.
- Mesures à H uniquement. temp_celsius, rain_1h, snow_1h, clouds_all et leurs quatre indicateurs *_missing. weather_main conserve le tableau trié des classes distinctes. Pour Spark ML, apprendre sur train un vocabulaire multi-étiquette, par exemple CountVectorizer binaire, et contrôler les classes inédites. weather_description, plus granulaire, est écartée pour limiter la redondance et les modalités rares. Pas de calendrier férié reconstruit à partir du futur.

## Enhanced Temporal · 56 variables au total

- Huit lag_kh et huit indicateurs *_missing. Pour k dans 1, 2, 3, 6, 12, 24, 48, 168, lire V(H+1−k). Un trou reste NULL. Les lags éloignés peuvent être présents quand un lag récent manque.
- rolling_mean et rolling_count sur 3, 6, 12 et 24 h. Chaque fenêtre couvre [H−N+1, H] et ignore les volumes absents. rolling_std sur 3 et 24 h est l’écart-type échantillonnal, NULL sous deux mesures. rolling_min et rolling_max sur 24 h. rolling_coverage_24h est le nombre observé divisé par 24, y compris au début de la série.
- Avec a = V(H), b = V(H−1), c = V(H−2), delta = a−b, absolute_change = |a−b|, relative_change = (a−b)/b si b > 0, trend_3h = (a−c)/2 en véhicules par heure de décalage, acceleration = a−2b+c. Les opérandes requis manquants propagent NULL.

Les [disponibilités](../results/features/feature_availability.json) sont des effectifs et fractions non nuls par ensemble avant imputation. Un indicateur constant dans le train pourra être exclu à l’étape ML. Aucune normalisation ni imputation apprise ici.
