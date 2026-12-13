# Phase 6 · Prévision en flux et reprise

Le [guide de démonstration](DEMO_GUIDE.md) contient les commandes de lancement. Le cours BigData-streaming_fr motive les fenêtres en temps événementiel, le retard toléré et le mode Append. Le TP Structured_streaming_Lab_pyspark sert de base au cycle de vie des requêtes, aux agrégations et aux alertes. Le moteur traite un rejeu historique accéléré du seul compteur ouest ATR 301. Il ne reçoit aucune donnée routière en direct.

## Architecture

1. replay.init extrait avec Spark une tranche Silver du test et un contexte séparé de 167 positions horaires strictement antérieures au début demandé. Les lacunes restent absentes. La liste à publier contient uniquement des mesures. Le simulateur autonome ajoute l’heure de publication UTC et déplace chaque fichier JSONL terminé de staging vers incoming par renommage local. Les noms déterministes désignent l’index initial du fichier. Une reprise saute les fichiers déjà livrés. La cadence est configurable. Un délai minimal de 10 ms sépare les écritures accélérées pour limiter les égalités d’horodatage des fichiers.
2. La requête forecast lit les lignes via readStream.text, puis from_json applique le StructType EVENT et conserve le texte brut pour la quarantaine. Le timestamp événementiel est un libellé local exact à l’heure. Le contrat impose ATR301, W et l’identifiant dérivé de cette heure. Volume entier entre 0 et 10 000. Les mesures météo numériques NULL sont admises, avec les bornes Silver converties en °C. Le tableau météo accepte les classes inconnues et le tableau vide. Les champs utiles sont projetés explicitement. Un événement malformé ou de volume invalide est isolé. Aucun champ de cible ou de météo future ne participe à l’inférence.
3. foreachBatch trie les lignes du lot par heure puis par instant de publication et texte. Pour chaque heure, la première ligne valide gagne. Les doublons dans le contexte actif sont isolés. Les heures antérieures au début ou hors ordre par rapport au dernier lot publié sont rejetées sans révision du passé. Une répétition au-delà de l’historique actif est comptée comme tardive. Pour cet unique capteur, l’identifiant canonique est une fonction injective du libellé horaire. Un événement valide trop avancé dans la période peut donc rendre des heures intermédiaires irrecevables. Le simulateur ordonné est la source prévue.
4. Le moteur charge une fois le PipelineModel du champion et son manifeste. À une seule origine il appelle src.inference.forecast. Sur plusieurs origines, build_features construit la grille locale du contexte et du lot, puis predict traite les origines du lot conjointement. Les lags et fenêtres finissent à H. Les valeurs postérieures dans le lot n’alimentent ni la météo ni les lags de H. La fonction annotate réutilise les seuils du train. La dernière mesure H doit déjà être disponible. Aucun fit, aucune lecture des prévisions Gold pendant le flux.
5. Les sorties et l’état sont écrits dans un unique dossier temporaire puis publiés ensemble par renommage. Deux requêtes indépendantes lisent uniquement les fichiers accepted.jsonl des lots publiés. Le simulateur ne connaît pas les prévisions. Les agrégations n’utilisent pas les événements en quarantaine.
6. Le module monitoring vérifie hors ligne la parité sur les origines communes avec les prédictions de test Gold. Il consolide les traces et génère les figures. Le notebook 06 relit ces résultats sans modifier les checkpoints.

## Temps, fenêtres et état

event_time est l’heure historique locale d’UCI. L’historique ML est reconstruit en TIMESTAMP_NTZ. Spark SQL est réglé sur UTC. Les fenêtres utilisent une colonne technique clock en TimestampType classique construite en interprétant les composants locaux comme UTC. Le suffixe Z du watermark exprime cette convention de calcul. Il ne résout pas les ambiguïtés de l’heure civile du Minnesota. ingestion_time est l’heure réelle UTC avant écriture du fichier. processing_time correspond au début du callback, en UTC. Les soustractions de latence portent exclusivement sur des horloges réelles.

Les fenêtres fixes de 3 h décrivent des blocs successifs de la journée. Les fenêtres de 6 h décalées de 1 h lissent la série tout en gardant une restitution horaire. La borne de fin est exclue. Un volume absent ne compte ni dans la moyenne ni dans l’effectif. Le seuil de charge élevée est 4 928 véhicules/h. Les contributions des fenêtres glissantes se recouvrent.

Le watermark par défaut suit le maximum événementiel observé avec un retard de 2 h historiques. Les requêtes avec état écrivent les fenêtres finalisées en Append dans le sink Parquet natif. Un dernier lot sans événement peut faire avancer le watermark. Les fenêtres restantes ne sont pas forcées à la clôture. Une pause de vingt minutes réelles ne fait pas progresser l’horloge historique.

La requête indépendante probe reproduit la fenêtre glissante dans une source de test isolée. Après épuisement des fichiers, elle reprend son checkpoint et reçoit une ancienne mesure. Les six contributions aux fenêtres déjà fermées sont rejetées par Spark. Ce test distingue le watermark de la politique stricte hors ordre de forecast.

## Publication, panne et reprise

Un seul moteur par session est autorisé par verrou local. Une session correspond à un identifiant de démonstration. Chaque requête a son propre checkpoint sous checkpoints/SESSION/NOM. L’id Spark reste stable après reprise et runId change. Le checkpoint du moteur ne remplace pas son état métier.

Pour le lot b, le moteur relit exclusivement state.json du lot b−1. L’état garde au plus 168 libellés observés de H−167 à H, la dernière prévision et les sommes d’erreurs. Le dossier committed/BBBBBBBBBBBB est la frontière de visibilité. Avant renommage, une interruption ne rend aucun résultat partiel visible. Après renommage, une nouvelle exécution du même batchId constate le dossier et ne réécrit rien. La récupération est testée par exception volontaire entre publication et validation de l’offset. Les fichiers temporaires abandonnés restent hors des lectures. Les sinks Parquet de fenêtres utilisent leur journal Spark et leurs checkpoints dédiés.

Cette cohérence suppose un stockage WSL local sur un même système de fichiers, des sources immuables, un seul producteur et un seul moteur par session, un modèle et des seuils figés, et la conservation conjointe des checkpoints et des dossiers publiés. Aucune garantie générale exactly-once pour une panne matérielle, un système distribué ou des notifications externes. En cas de perte de checkpoint, choisir une nouvelle session.

## Évaluation différée

Une prévision est évaluée seulement si la prochaine heure acceptée coïncide avec sa cible, y compris entre lots. Les observations d’un lot sont parcourues chronologiquement une fois les prévisions causales calculées. Les prévisions sans cible restent dans predictions et n’ont pas de ligne evaluations. Avec le rejet des retards, une cible définitivement sautée n’est pas réévaluée. Le biais est prévision moins observation. La MAE progressive utilise la somme des valeurs absolues et la RMSE la racine de la moyenne des carrés. HIGH ou CRITICAL définit le positif pour l’évaluation des alertes. La charge est un indicateur relatif de volume sans vérité terrain de congestion physique.

## Résultats de référence

La session de référence suit le scénario de src.streaming.demo. Le résumé local `results/streaming/streaming_summary.json` identifie la session effectivement auditée en dernier. Les durées suivantes sont celles de l’exécution de référence, dans une JVM déjà utilisée par les tests.

La simulation couvre le 9 mars 2018 à 12 h au 11 mars à 13 h, avec 167 heures de contexte. Les quatre fichiers historiques de 12 observations sont suivis d’un fichier de contrôle de cinq entrées. Le dernier contient deux doublons, un volume négatif, une entrée malformée et une mesure antérieure au début. Le flux produit donc 48 observations, 48 prévisions et 9 alertes pour 53 lignes lues. Les cinq rejets sont conservés séparément. La sonde de retard ne fait pas partie des 53 entrées.

| Lot | Prévisions | Alertes | Nouvelles erreurs | MAE cumulée | Variables et inférence (s) |
|---|---:|---:|---:|---:|---:|
| 0 | 12 | 5 | 11 | 187,89 | 2,69 |
| 1, incident puis reprise | 12 | 1 | 11 | 189,05 | 2,07 |
| 2 | 12 | 3 | 12 | 224,41 | 1,98 |
| 3 | 12 | 0 | 11 | 198,66 | 3,09 |
| 4, contrôles | 0 | 0 | 0 | 198,66 | — |

Le 10 et le 11 mars à 02 h sont absents. Sous l’hypothèse d’une horloge civile du Minnesota, le 11 mars correspond au passage à l’heure d’été. Le 11 mars à 14 h dépasse le rejeu. Il reste donc 45 cibles effectivement reçues, avec une MAE de 198,66, une RMSE de 277,87 et un biais de −126,51 véhicules/h. Parmi ces cibles, 9 vrais positifs, 33 vrais négatifs, 3 faux négatifs et aucune fausse alerte. Ces deux jours ne représentent pas les 5 697 cibles du test historique. Le contrôle indépendant de parité porte sur 46 origines car la dernière cible existe dans Gold. Aucune divergence de volume (tolérance absolue 10⁻⁷), de catégorie ou d’identifiant d’alerte.

Le dernier watermark est 2018-03-11T11:00:00.000Z selon la convention technique. Chaque requête de production a terminé quatre lots d’entrée et un de finalisation. Les 15 fenêtres fixes contiennent 43 contributions, dont 13 élevées. Les 47 fenêtres glissantes en contiennent 255, dont 78 élevées. Le maximum atteint 6 641 véhicules/h. Le test recalcule le nombre, la moyenne, le maximum et le nombre de charges élevées dans chaque intervalle. Les huit fenêtres glissantes encore en état à la fin ne sont pas des résultats finalisés.

L’incident du lot 1 intervient avant la présence de son fichier de commit Spark. Après reprise, le fichier existe, le contenu des prévisions est identique octet par octet et aucune observation, prévision ou alerte n’est dupliquée. Trois exécutions Spark de forecast utilisent le même query id. Le lot 1 rejoué ne relit aucune ligne dans le callback. Sa trace de reprise affiche donc 0 entrée et 109 ms, tandis que metrics.json du lot publié enregistre bien 12 entrées. Ne pas sommer numInputRows pour reconstituer le bilan métier après une interruption.

La publication des cinq fichiers prend en moyenne 0,45 ms par fichier, écriture et renommage locaux. L’attente entre préparation de l’événement et début du callback est en moyenne de 1,72 s par lot productif. Le callback productif prend 2,54 s en moyenne avant renommage, soit 4,73 prévisions/s de traitement actif. Les trois lots productifs confirmés directement par Spark rapportent 3,86, 5,40 et 3,34 entrées/s. Les vitesses inputRowsPerSecond peuvent valoir zéro lors du premier trigger d’une nouvelle exécution. Ces mesures sont distinctes du rythme du simulateur et du temps de démarrage.

Lors d’un essai séparé en mode processing-time avec trois requêtes simultanées et 24 observations, les deux premiers triggers d’inférence ont pris 9,48 et 8,57 s. Le réglage initial de 5 s a entraîné un retard. Le guide retient une période de 12 s et une publication toutes les 15 s comme point de départ. L’arrêt a été revérifié sur les mêmes checkpoints après correction d’une attente bloquante. Ces mesures locales ne sont pas des benchmarks de capacité.

## Contrat de lecture pour le futur dashboard

Résoudre d’abord la session choisie. Le préfixe R désigne data/streaming/SESSION. L’interface peut lire les petits fichiers JSONL localement ou charger les Parquet avec Spark. Ne jamais lire staging comme une sortie et ne pas mélanger les sessions. Prendre un instantané de la liste des dossiers numériques de R/committed puis lire uniquement ceux-ci. Un fichier JSONL absent dans un dossier validé représente zéro ligne pour cette table.

| Emplacement | Granularité et champs à exploiter |
|---|---|
| R/config.json et R/engine.json | Période, taille de fichier, version du modèle, seuils et délai de watermark |
| R/incoming/*.json | Entrées brutes du simulateur, diagnostic uniquement |
| R/publication/*.json | Nombre de lignes, date UTC de publication et durée de l’écriture en ms |
| R/committed/*/accepted.jsonl | Une mesure par event_id, event_time, ingestion_time, sensor_id, road_direction, traffic_volume, temp_celsius, rain_1h, snow_1h, clouds_all et weather_main |
| R/committed/*/predictions.jsonl | Une ligne par forecast_id, forecast_origin, target_time, observed_volume_at_origin, predicted_volume, observed_risk, predicted_risk, risk_increase, alert, alert_id, alert_time, explanation, recommendation, model_version, run_id, batch_id et processing_time |
| R/committed/*/alerts.jsonl | Sous-ensemble des prévisions avec alert vrai, clé alert_id |
| R/committed/*/evaluations.jsonl | Une observation cible par forecast_id, label, prediction, error, absolute_error, squared_error, actual_level, predicted_level et alert_result |
| R/committed/*/quarantine.jsonl | Motif et ligne brute, affichage restreint au diagnostic |
| R/committed/*/metrics.json | Effectifs du lot, latences et scores progressifs. Utiliser le dernier lot pour les valeurs cumulées |
| R/committed/*/state.json | État interne de reprise, non destiné aux graphiques |
| R/fixed et R/sliding | Parquet append. Clé composée du type, de start et end, avec observations, mean_volume, max_volume et high_count. Lire via le journal du sink Spark |
| R/progress/*.json | Trace par nom de requête, runId Spark et batchId. id est le query id, session est l’identifiant métier. durationMs, triggerExecution, eventTime.watermark et stateOperators proviennent de Spark |

Pour les cibles sans observation, faire une jointure gauche depuis predictions vers evaluations sur forecast_id. Un score absent doit être affiché comme indisponible. Le timestamp de l’alerte est l’origine historique. Le champ processing_time reste en UTC réel. Pour une alerte ancienne et une nouvelle prévision, conserver une seule clé par session et identifiant logique.

Les rapports hors ligne sont écrits sous results/streaming. batch_progress.jsonl concatène les traces Spark, batches.jsonl contient les compteurs métier des lots validés. Les quatre JSON de synthèse portent respectivement sur les sorties, la parité, la reprise et les cibles reçues. Les métriques de sondage sans addBatch sont exclues afin de ne pas masquer le prochain lot réel. La sonde probe, les fichiers préparatoires et les checkpoints ne sont pas des sources métier pour le dashboard.

## Identité du champion et reprise

Le champ `model_sha256` des deux manifestes couvre, en ordre de chemin relatif, le nom UTF-8 de chaque fichier suivi d’un octet nul et du SHA-256 binaire du contenu. Le manifeste racine et les fichiers de contrôle Hadoop .crc sont exclus. Une nouvelle sérialisation peut changer cette identité même à prédictions égales. Le condensat détecte une divergence avec le manifeste local, sans authentifier son auteur.

Au chargement et à la reprise, le moteur vérifie les fichiers puis compare version, empreinte, configuration d’inférence, watermark et quantiles du train à engine.json. Les sessions antérieures sans empreinte restent consultables. Leur reprise est refusée. Créer une nouvelle démo et conserver les anciens lots et checkpoints. Ne jamais ajouter manuellement une empreinte à une ancienne session.
