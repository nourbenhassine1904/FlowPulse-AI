# Phase 7 · Protocole expérimental

## Périmètre et reproduction

Campagne du 12 décembre 2026 UTC sous WSL, PySpark 3.5.8, local[4], pilote 4g, un exécuteur local. Utiliser la racine du projet et une seule JVM de travail à la fois. Les rapports suffisent pour les figures et le contrôle du contrat. Le notebook et la démo UI lisent Silver. La suite complète suppose aussi les artefacts des phases 1 à 6, le champion et le rejeu audité de 48 observations.

```bash
.venv/bin/python -m pytest tests/test_optimization.py -q -k campaign
.venv/bin/python -m src.optimization.figures
.venv/bin/python -m scripts.check_notebooks --only 07
.venv/bin/python -m pytest tests -q
```

Pour une **nouvelle** campagne seulement, conserver une copie des rapports précédents dans un autre espace de travail. Les commandes suivantes remplacent les synthèses du répertoire courant. Elles ne sont pas requises pour lire les résultats.

```bash
.venv/bin/python -m src.optimization.benchmarks
.venv/bin/python -m src.optimization.streaming
.venv/bin/python -m src.optimization.figures
```

Chaque batch écrit dans un nouveau dossier data/benchmarks/batch_* avec métadonnées, mesures JSONL, plans, formats et événements. Le module src.optimization.report prend ce dossier en argument pour réexporter une campagne complète sans Spark. L'essai interrompu pendant l'échauffement ×100 a été écarté intégralement. Son contrôle mélangeait deux clés de comparaison. Seule la campagne complète corrigée alimente les tableaux. Garder localement les événements, journaux, chemins, sessions, modèles et checkpoints. Ne jamais fusionner les répétitions de deux campagnes.

## Mesurer le travail effectif

- Démarrage de session mesuré séparément à 4 623 ms. Une JVM reste chaude. L'itération 0 échauffe les 56 cas. Les itérations 1, 2 et 3 alternent l'ordre des variantes au sein des familles. Pas de purge des caches système. Les fluctuations du pilote, du JIT, du GC et du stockage local restent possibles.
- Deux chronométrages avec perf_counter séparent construction paresseuse (build_ms) et action bloquante (ms). La lecture effective et la planification restante sont dans l'action. L'écriture inclut la projection et la finalisation des fichiers. Les contrôles, la capture du plan et le relevé du stockage suivent le chronométrage. Les plans de l'itération 1 montrent la requête exécutée, ou la source de l'écriture pour write_*.
- Collecter seulement les résumés, au plus 168 groupes. Pour forcer le calcul des colonnes, combiner effectif, somme du trafic et somme des xxhash64 des champs sélectionnés. Comparer les signatures des résultats triés entre variantes. Une empreinte seule ne prouve pas l'égalité ligne par ligne. Les formats ont aussi un contrôle exact par exceptAll dans les deux sens à l'échauffement.
- Rapporter médiane, bornes observées et écart-type population des trois mesures. Calculer les totaux du cache par répétition avant la médiane. Débit logique en lignes/s = 1 000 × entrées / ms. Accélération S = médiane de référence / médiane candidate. Temps économisé en % = 100 × (1 − 1/S). Sous 1, S indique un ralentissement. Trois mesures ne suffisent pas à établir une significativité statistique.

## Variables contrôlées

| Famille | Comparaison |
|---|---|
| Formats | Même projection de huit champs Silver, tableaux en JSON, horodatage sans fuseau, CSV à schéma explicite et Parquet Snappy. Somme des octets part-*. Lecture complète, volume seul, seuil ≥ 4 928 et agrégation jour de semaine × heure. |
| Cache | Intermédiaire agrégé par heure, jour et nombre de conditions météo. Une première action incluant le remplissage puis trois lectures. Sans stockage, cache DataFrame désérialisé ou MEMORY_AND_DISK sérialisé. Enregistrement et libération bloquante hors total. Vérifier zéro partition conservée en sortie. |
| Parallélisme | AQE et diffusion automatique désactivés. Comparer 2, 4, 8, 16, 32, 200 partitions de shuffle à entrée identique. Séparément comparer quatre partitions sources à deux par coalesce ou repartition avec décompte par partition. |
| AQE et jointure | Basculer AQE à 32 partitions en gardant le tri-fusion. Autre série à huit partitions sans AQE, dimension de 24 heures unique jointe puis agrégée par période de pointe, hints merge et broadcast. Restaurer les réglages en sortie. |
| Charge | Facteurs 1, 10, 50, 100 par explode de séquences de sensor_id. Génération incluse, sans écriture massive. Vérifier par groupe les effectifs et volumes divisés par le facteur. Aucune réplique utilisée pour le ML. |
| Fenêtres | Consommer lag_1h, lag_168h, rolling_mean_24h et rolling_count_24h du constructeur réel. Ce diagnostic couvre cette projection, pas toute l'écriture Gold. |

## Streaming

Un échauffement de 12 observations précède trois tours en ordre tournant. Chaque essai utilise un identifiant neuf, les mêmes 48 observations, un fichier par déclenchement, un trigger de 1 s, un watermark de 2 h et le champion existant. Publier 4, 12 ou 24 lignes toutes les 1, 3 ou 6 s. La cadence nominale reste de quatre observations/s. Les fenêtres fixes et glissantes sont drainées séparément en availableNow après la prévision. La concurrence des trois requêtes et l'effet propre du trigger ne sont donc pas mesurés.

Le délai part de ingestion_time et finit au retour du traitement après publication atomique du résultat. Il exclut la constitution du fichier. L'attente précède le traitement, l'inférence fait partie du callback. Le débit actif utilise la somme des callbacks et le débit mural la durée entre première publication et dernier retour. Le premier lot est déjà complet, ce qui peut porter le débit mural au-dessus de la cadence nominale. Résumer chaque essai puis prendre la médiane des trois essais, sans additionner les médianes. Comparer origine, volume prévu, risque et identifiant d'alerte sur toute la séquence.

Voir [interprétation et contrat](MONITORING_OPTIMIZATION.md) et [consultation des interfaces](DEMO_GUIDE.md).
