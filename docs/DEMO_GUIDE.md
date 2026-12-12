# Démonstration locale · phase 6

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
