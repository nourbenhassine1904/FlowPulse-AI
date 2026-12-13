# Démonstration locale · phases 6 à 8

## Parcours recommandé pour la soutenance

1. Depuis la racine WSL, lancer `.venv/bin/python -m streamlit run app/main.py` et ouvrir [localhost:8501](http://localhost:8501) dans Chrome sous Windows. Si le serveur est déjà actif, utiliser directement le lien.
2. Montrer l’origine UCI et le compteur unique dans Overview. Dans Traffic Analytics, comparer les profils de semaine et de week-end puis montrer les trous de couverture.
3. Dans AI Forecasting, choisir une cible, vérifier l’heure d’origine et lire l’erreur. Distinguer le classement des modèles sur validation du bilan sur test.
4. Ouvrir Live Command Center et lancer `.venv/bin/python -m scripts.demo_live` dans le deuxième terminal. Sélectionner la nouvelle démo en vérifiant l’heure affichée. Les données apparaissent après le premier commit. Attendre les quatre lots de douze observations. Le premier calcul à froid peut approcher une période entière.
5. Montrer qu’une prévision apparaît avant sa cible observée. Vérifier les alertes, les évaluations différées, puis les fenêtres et le watermark après leur progression. L’arrêt du moteur est automatique. L’application reste ouverte. Si Spark est indisponible, sélectionner la démo terminée et annoncer explicitement la consultation de l’historique.
6. Dans Congestion & Alerts, franchir le seuil p90 avec le curseur. Dans Spark Performance, sélectionner join_strategy pour expliquer le ralentissement observé. Conclure avec la grille temporelle et les frontières de test de Data Quality & Architecture.
7. Arrêter Streamlit avec Ctrl+C dans son terminal. Les [instructions de reprise](APPLICATION.md) et les [captures Chrome](../results/application/screenshots/) sont disponibles hors ligne.

## Scénario de reprise de phase 6

Depuis la racine WSL, conserver les couches Silver et Gold, le catalogue, les seuils et models/forecast_champion. Utiliser une seule session JVM lourde à la fois. Choisir un identifiant inédit par démonstration, lettres, chiffres, tirets et soulignés. Une session existante ne sera pas écrasée.

## Parcours court avec incident contrôlé

```bash
.venv/bin/python -m src.streaming.demo soutenance01
.venv/bin/python -m src.streaming.monitoring soutenance01
.venv/bin/python -m scripts.check_notebooks --only 06
```

Le premier programme lance des requêtes disponibles jusqu’à épuisement des fichiers présents (availableNow). Le journal ERROR contenant INCIDENT_APRES_PUBLICATION est attendu une seule fois. Le script intercepte cette exception précise et redémarre la requête. Vérifier la sortie normale du programme puis les rapports. La commande monitoring réécrit la synthèse de la dernière session auditée dans results/streaming. Les lots et preuves originaux restent sous data/streaming par session. Réserver le notebook 06 à une session suffisamment longue pour avoir des fenêtres finalisées.

## Présentation interactive à deux terminaux

Initialiser une fois, puis démarrer le moteur dans le terminal 1. Attendre la fin de l’initialisation avant de publier. Le modèle reste chargé en mémoire.

```bash
.venv/bin/python -m src.streaming.replay init live01 --start "2018-03-09 12:00:00" --limit 48 --size 4
FLOWPULSE_WSL=1 .venv/bin/python -m src.streaming.engine live01 --files 1 --period "12 seconds" --watermark "2 hours"
```

Utiliser FLOWPULSE_WSL=1 uniquement sur une interface WSL privée isolée. Pour rester en boucle locale, omettre ce préfixe. Lire l’adresse Spark UI affichée dans le terminal. Examiner Structured Streaming, les trois requêtes, les débits et l’état des fenêtres.

Publier dans le terminal 2. Ce processus ne démarre pas de JVM.

```bash
.venv/bin/python -m src.streaming.replay publish live01 --interval 15 --files 3
.venv/bin/python -m src.streaming.engine live01 --status
.venv/bin/python -m src.streaming.replay publish live01 --interval 15
```

Le premier appel publie trois fichiers, le second reprend au premier fichier absent. Sans --files, la publication continue jusqu’à épuisement de la période. Interrompre le simulateur avec Ctrl+C si nécessaire. Pour une période plus longue, indiquer --end "2018-03-15 23:00:00" à l’initialisation en retirant --limit 48. Sans bornes supplémentaires, la lecture cesse à la fin du test. Ne jamais boucler sur les mêmes timestamps. Un seul producteur par session. Les fichiers sources sont immuables.

Contrôler puis arrêter proprement depuis le terminal 2.

```bash
.venv/bin/python -m src.streaming.engine live01 --status
.venv/bin/python -m src.streaming.engine live01 --stop
```

Attendre le retour du terminal 1. Pour reprendre en continu, relancer exactement la commande moteur avec le même identifiant. Pour vider les arrivées restantes et finaliser les fenêtres permises par le watermark, utiliser le mode fini puis produire les rapports.

```bash
.venv/bin/python -m src.streaming.engine live01 --once
.venv/bin/python -m src.streaming.monitoring live01
```

Un arrêt peut interrompre un lot en cours. La prochaine exécution repart du checkpoint et ignore tout dossier déjà publié. Ne jamais effacer les entrées, les checkpoints ou les lots. Ne jamais réutiliser un identifiant avec une autre version du modèle, une autre période ou une autre politique de temps. Pour un nouveau scénario, remplacer live01 par live02 dès l’initialisation.

## Contrôle de qualité

```bash
.venv/bin/python -m pytest tests/test_streaming.py -q
.venv/bin/python -m pytest tests -q
```

La suite d’intégration lance de vraies requêtes et conserve des sessions uniques test_… et live_…. Elle nécessite les artefacts locaux des phases précédentes. Exécuter les commandes successivement, sans moteur interactif actif. Voir [le contrat des tables](STRUCTURED_STREAMING.md).

## Phase 7 · Examiner Spark en direct

Depuis la racine, terminer les autres sessions Spark et rester en boucle locale. Ne pas publier les ports ou les captures contenant chemins, identifiants et propriétés de la machine.

```bash
.venv/bin/python -m src.optimization.ui --seconds 300
```

1. Ouvrir dans le navigateur l’adresse imprimée par le terminal. La vérification locale a répondu HTTP 200 sur http://127.0.0.1:4040. Le port peut changer. L’Application ID permet de distinguer les sessions.
2. Dans Jobs, retrouver le cache initial et sa réutilisation. Ouvrir Stages pour comparer les tâches, les lectures et écritures de shuffle, le spill et le GC. Dans Executors, repérer l’exécuteur local et ses quatre cœurs.
3. Dans Storage, examiner l’intermédiaire matérialisé pendant la pause. Dans SQL / DataFrame, comparer SortMergeJoin et BroadcastHashJoin puis repérer l’agrégation finale. Dans Environment, contrôler les paramètres explicitement définis. La sortie du programme libère le cache et ferme l’interface.
4. Pour Structured Streaming, utiliser séparément le moteur en direct de phase 6 avec un identifiant inédit. Surveiller la durée du trigger, le nombre de lignes reçues, le watermark et les lignes d’état. Pour la variante à 12 observations, remplacer --size 4 par --size 12 dès l’initialisation et conserver les intervalles prudents du guide. Ne pas modifier une session existante.

## Revoir la campagne après arrêt

```bash
.venv/bin/python -m src.optimization.history --seconds 300
```

Le serveur lance le binaire de PySpark sur http://127.0.0.1:18080 et sélectionne le répertoire d’événements batch le plus récent. Attendre le message de chargement puis ouvrir FlowPulse-Performance. Chercher par exemple les groupes aqe_join_0-1 et aqe_join_1-1 dans Jobs et comparer les stages finaux. Le contrôle local a confirmé la présence de l’application via l’API. Le message SIGNAL TERM à la fin de la pause correspond à l’arrêt prévu du serveur.

Sur une autre machine sans événements bruts, ouvrir directement les [mesures](../results/optimization/benchmark_results.csv), les [plans](../results/optimization/plans/) et les [figures](../results/optimization/figures/). Le [contrat de lecture](MONITORING_OPTIMIZATION.md) détaille le rapprochement par identifiant.

## Répétition finale sous Windows et WSL2

Pendant le rejeu, ouvrir l’URL Spark UI affichée, puis Structured Streaming. Le test depuis Windows sur cette installation a échoué sur localhost:4040 alors que la même page répondait dans WSL. Si l’interface WSL est privée et isolée, démarrer directement la démonstration avec la commande suivante dans le deuxième terminal.

```bash
FLOWPULSE_WSL=1 .venv/bin/python -m scripts.demo_live
```

Ce préfixe concerne le pilote Spark et son interface. Laisser Streamlit en boucle locale. Utiliser l’adresse privée affichée pour cette exécution, susceptible de changer après redémarrage. Ne pas publier les ports. Le contrôle Windows de la page Jobs a donné HTTP 200 avec ce mode sur la démo courte src.optimization.ui. Le rejeu intégré a été exécuté en boucle locale.

Revenir au tableau de bord et vérifier séparément les 48 observations, le drainage et l’arrêt du moteur. Montrer les alertes HIGH et CRITICAL, les 45 évaluations différées et les fenêtres encore ouvertes au-delà du watermark. Dans Spark Performance, opposer le gain de lecture Parquet au surcoût de la jointure diffusée, puis expliquer la réplication logique ×100.

**Secours** · Sélectionner une démo antérieure indiquée « Session terminée » avec 48/48 observations et drainage confirmé. Annoncer qu’il s’agit d’un rejeu historique enregistré. Sans session locale, consulter les captures et les résultats du README. Le History Server nécessite les événements locaux. Les graphiques de performance restent disponibles sans JVM.
