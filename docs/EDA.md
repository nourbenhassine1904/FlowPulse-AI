# Trafic sur l’I-94 · exploration Spark SQL

Les [agrégats](../results/eda/eda_summary.json) distinguent explicitement le corpus entier et la période d’entraînement. Les [figures](../results/eda/figures/) portent la même indication. Unité de trafic, véhicules par heure au compteur ouest. Chaque libellé horaire Silver a le même poids.

## Couverture et distribution · corpus entier

Du 2 octobre 2012 à 09 h au 30 septembre 2018 à 23 h, 40 575 heures observées sur 52 551, soit 77,21 %. Moyenne 3 290,65, médiane 3 427, écart-type échantillonnal 1 984,77, extrêmes 0 et 7 280. Les percentiles exacts 5, 25, 75 et 95 valent 341, 1 248,5, 4 952 et 6 217. Les colonnes météo ont 10 températures et une pluie manquantes.

| Année | Observé / possible | Couverture | Moyenne |
|---|---:|---:|---:|
| 2012 partielle | 2 103 / 2 175 | 96,69 % | 3 227 |
| 2013 | 7 294 / 8 760 | 83,26 % | 3 310 |
| 2014 | 4 501 / 8 760 | 51,38 % | 3 270 |
| 2015 | 3 593 / 8 760 | 41,02 % | 3 258 |
| 2016 | 7 838 / 8 784 | 89,23 % | 3 194 |
| 2017 | 8 713 / 8 760 | 99,46 % | 3 377 |
| 2018 partielle | 6 533 / 6 552 | 99,71 % | 3 324 |

Les dénominateurs sont bornés par les dates de collecte. Sur 2 588 interruptions, 2 192 durent une heure. La plus longue couvre 7 386 heures, du 8 août 2014 à 02 h au 11 juin 2015 à 19 h inclus. La plus longue série observée dure 1 915 heures. De septembre 2014 à mai 2015 inclus, les moyennes mensuelles sont indéfinies. Les variations annuelles peuvent refléter les heures disponibles.

![Couverture](../results/eda/figures/coverage.png)

## Profils temporels · entraînement

La période jusqu’au 10 juin 2017 à 14 h contient 29 156 observations Silver, y compris celles sans voisin immédiat. Moyenne 3 268,52 et médiane 3 374. Les 26 591 paires supervisées constituent un sous-ensemble différent.

Du lundi au vendredi, le maximum matinal est à 7 h (6 067, n = 849) et celui de l’après-midi à 16 h (6 200, n = 881). À 7 h le week-end, la moyenne tombe à 1 586 (n = 349). Le vendredi atteint 3 642 en moyenne et 4 210,5 en médiane contre 2 396 et 2 317 le dimanche. Les moyennes mensuelles regroupées vont de 3 016 en décembre à 3 420 en juin. Calendrier et couverture changent ensemble.

![Profils](../results/eda/figures/clock.png)

| Décalage (h) | Paires exactes | Pearson |
|---:|---:|---:|
| 1 | 26 591 | 0,914 |
| 2 | 27 480 | 0,725 |
| 3 | 26 830 | 0,516 |
| 6 | 27 314 | −0,030 |
| 12 | 27 002 | −0,614 |
| 24 | 27 017 | 0,863 |
| 48 | 26 740 | 0,739 |
| 168 | 26 137 | 0,947 |

La jointure exige les deux extrémités, sans exiger de continuité intermédiaire. La répétition hebdomadaire justifie une référence J−7. Ces corrélations ne mesurent pas l’erreur d’une prévision.

## Météo et fêtes

Sur le train, les corrélations avec température, pluie, neige et nuages valent respectivement 0,140, −0,016, −0,002 et 0,045. Seulement 31 heures avec neige mesurée positive, contre 1 989 heures classées Snow. Les champs décrivent des phénomènes différents. Les moyennes pour météo multiple et simple valent 3 071 (3 694 h) et 3 297 (25 462 h). L’explosion du tableau distinct weather_main est réservée au profil par classe. Une même heure peut contribuer à plusieurs classes. Ne pas sommer ces effectifs ou volumes.

La moyenne avec pluie est de 3 336 (1 653 h) contre 3 264 à sec (27 502 h). À heure et jour de semaine identiques, la différence moyenne pluie moins sec pondérée par les effectifs pluvieux des 168 strates devient −35. La saison, les jours spéciaux et la sélection des heures disponibles restent des facteurs possibles. Aucune interprétation causale.

Sur tout le corpus, les 53 dates signalées portent leur indication à minuit uniquement. La catégorie None reste valide. Pour l’analyse descriptive du train, une jointure sur la date propage le signal à la journée. À 7 h, 3 143 véhicules en moyenne sur 34 dates signalées contre 4 809 sur 1 164 autres dates. Un minuit absent peut masquer une fête. Sans calendrier externe garanti, cette variable reste exclue du modèle.

## Requêtes et tables

Voir [SQL et plans explain formatted](../results/eda/plans.txt) et [src/analytics.py](../src/analytics.py). La vue traffic_silver couvre le corpus, traffic_train impose la borne avant les agrégations. Exemple de lecture du profil du matin, avec jour zéro le lundi.

```sql
SELECT weekday(date_time) AS jour, count(*) AS n,
       avg(traffic_volume) AS moyenne, median(traffic_volume) AS mediane
FROM traffic_train
WHERE hour(date_time) = 7
GROUP BY 1 ORDER BY 1
```

- clock combine CASE WHEN et agrégation par heure et type de jour. peaks filtre deux plages puis classe les moyennes par ROW_NUMBER avec départage horaire.
- holiday_dates teste les éléments des tableaux. holiday_profile utilise une jointure gauche avec les dates distinctes pour préserver les heures. rain_adjusted compare les strates communes.
- Les tables Parquet de data/gold/analytics portent les mêmes noms que les clés des agrégats. day et runs restent en Parquet pour éviter leur collecte. lengths fournit la distribution des durées. Les quantiles des profils sont P10, P25, P75 et P90. full_stats et train_stats utilisent P5, P25, P75 et P95. La matrice de corrélation et les statistiques globales figurent dans le JSON.
