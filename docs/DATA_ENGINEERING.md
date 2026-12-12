# De l’observation météo à l’heure de trafic

## Provenance et ingestion

John Hogue, [Metro Interstate Traffic Volume, UCI 492](https://archive.ics.uci.edu/dataset/492/metro+interstate+traffic+volume), DOI 10.24432/C5X60B, [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). Le compteur ATR 301 mesure le trafic vers l’ouest sur l’I‑94 dans la région de Minneapolis–Saint Paul. On ne dispose ni de vitesses ni de véritables étiquettes de congestion.

Le ZIP original contient un CSV compressé en gzip. Le script conserve le ZIP, extrait le CSV et consigne les deux SHA‑256 dans data/raw/metadata.json. L’empreinte de référence du ZIP provient du premier téléchargement HTTPS. Elle permet de repérer un changement ultérieur de version. Spark vérifie l’en-tête et applique le schéma explicite en mode FAILFAST. Bronze préserve les observations en Parquet.

| Champs Bronze | Types Spark | Sens |
|---|---|---|
| holiday, weather_main, weather_description | string | Fête, classe et description météo |
| temp, rain_1h, snow_1h | double | Kelvin, pluie et neige horaires en mm |
| clouds_all, traffic_volume | int | Couverture en %, volume horaire |
| date_time | string | Horodatage local source |

## Audit Spark

Du 2 octobre 2012 à 09 h au 30 septembre 2018 à 23 h inclus, 48 204 lignes et 9 colonnes. Aucun nul, texte vide ni horaire invalide. On compte 12 modalités de calendrier, 11 classes et 38 descriptions météo. Les 48 143 occurrences de « None » signalent l’absence de fête. Les profils contiennent les fréquences et les statistiques numériques, dont les quantiles approximatifs de Spark.

Sur 40 575 heures distinctes, 5 445 ont plusieurs lignes et 5 430 plusieurs états météo distincts. Aucune heure ne porte deux volumes différents. Les 7 629 lignes excédentaires comprennent 17 doublons exacts. Une somme par heure compterait plusieurs fois les mêmes véhicules.

## Règles Silver

1. Lire l’heure locale indiquée « local CST » par UCI en TIMESTAMP_NTZ. La session est fixée à UTC pour les opérations dépendantes du fuseau. Les heures sources restent inchangées.
2. Compter les lignes par heure puis dédupliquer sur les neuf champs. Conserver records, unique_records et weather_count. Collecter les volumes distincts et interrompre la publication en cas de contradiction. Les zéros restent observés. Le trafic varie de 0 à 7 280, avec une médiane horaire approximative de 3 427.
3. Appliquer des bornes de contrôle fixes et larges pour détecter les erreurs grossières sans apprendre de seuil sur le futur. Elles sont heuristiques, sauf la borne de pourcentage. Les plages inclusives sont 200–330 K, 0–300 mm de pluie, 0–100 mm de neige, 0–100 % de nuages et 0–10 000 véhicules. Un volume hors plage impose une revue. Dix mesures à 0 K et une pluie de 9 831,3 mm le 11 juillet 2016 à 17 h sont écartées du calcul météo. Aucun autre dépassement. Les compteurs flag_* portent sur les lignes dédupliquées. Le rapport d’anomalies garde les valeurs brutes et leurs dates.
4. Calculer la médiane des mesures valides de chaque heure, robuste aux extrêmes et sans cumul des précipitations répétées. Soustraire 273,15 à la température et arrondir au millième. Garder chaque catégorie sous forme de tableau distinct trié pour éviter un choix arbitraire. Les fréquences Silver comptent les heures contenant chaque modalité et peuvent donc se chevaucher. Les associations exactes entre catégories restent consultables dans Bronze.
5. Écrire 40 575 lignes Silver. Seules 10 températures et une pluie restent nulles. L’imputation sera ajustée sur l’entraînement uniquement.

## Temps et limites

Une anti-jointure sur les 52 551 libellés horaires possibles donne 11 976 absences, détaillées dans missing_hours.csv. Aucune ligne fictive n’est ajoutée. Sous l’hypothèse America/Chicago, six heures de printemps inexistantes font partie des absences. Six heures d’automne seraient ambiguës, dont quatre observées. Voir civil_time_check dans anomaly_summary.json. Le CSV ne donne aucun décalage UTC pour distinguer deux passages à la même heure. Une répétition peut aussi provenir de la météo. Le regroupement conserve donc une ligne par libellé local sans prétendre reconstruire tous les instants physiques. Pour H+1, vérifier l’écart horaire exact et examiner séparément les transitions.

## Reproduction

Depuis la racine, exécuter les [commandes du README](../README.md). Les cinq rapports se trouvent dans results/data_quality/. Deux exécutions complètes ont donné un résumé identique et aucune différence multiensemble entre les lignes Silver. Les couples heure et volume distincts de Bronze ont été retrouvés dans Silver.
