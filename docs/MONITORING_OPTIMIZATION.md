# Phase 7 · Performances Spark sur le trafic I-94

**Décision locale.** Garder Parquet, huit partitions de shuffle avec AQE comme point de départ, et réserver le cache aux calculs réutilisés. Aucune modification du modèle ou des fenêtres de production. Voir le [protocole](BENCHMARK_PROTOCOL.md) et les [rapports](../results/optimization/).

Les 224 actions ont réussi, dont 56 échauffements exclus des statistiques. Les 56 plans correspondent aux 56 cas. Les six synthèses supplémentaires regroupent les actions de cache. Les variantes comparables ont les mêmes résultats métier. Silver contient 40 575 observations totalisant 133 518 143 véhicules comptés. Le filtre retient 10 377 lignes et un volume de 59 217 632. Les deux jointures retrouvent 13 399 lignes de pointe et 27 176 hors pointe.

## Durées et arbitrages

Médianes en ms avec minimum–maximum entre crochets. Un gain positif indique du temps économisé. Chaque ligne a sa propre référence.

| Travail | Référence | Variante | Accélération | Gain |
|---|---:|---:|---:|---:|
| Écriture CSV → Parquet | 314,4 [239,6–339,7] | 256,6 [244,8–302,0] | 1,22× | 18,4 % |
| Lecture complète | 263,9 [191,5–265,1] | 91,6 [87,5–112,2] | 2,88× | 65,3 % |
| Volume seul | 120,1 [84,2–153,5] | 88,8 [66,4–105,0] | 1,35× | 26,1 % |
| Filtre | 165,4 [124,0–175,1] | 76,1 [71,5–93,3] | 2,17× | 54,0 % |
| Jour × heure | 189,4 [147,9–207,0] | 134,8 [93,1–171,9] | 1,41× | 28,9 % |
| Quatre actions sans cache → cache | 633,9 [568,0–744,4] | 482,9 [481,3–549,8] | 1,31× | 23,8 % |
| Même base → persist sérialisé | 633,9 [568,0–744,4] | 550,9 [396,8–635,3] | 1,15× | 13,1 % |
| AQE sur agrégation | 177,6 [160,8–196,3] | 92,2 [81,5–119,7] | 1,93× | 48,1 % |
| AQE sur jointure triée | 258,7 [256,8–285,3] | 152,1 [134,7–191,4] | 1,70× | 41,2 % |
| Tri-fusion → diffusion | 160,3 [96,6–183,2] | 232,4 [149,6–269,4] | 0,69× | −45,0 % |

![Gains positifs et négatifs](../results/optimization/figures/gains.png)

**Stockage.** Les trois écritures donnent 2 930 942 octets en CSV et 644 936 en Parquet, soit 78,0 % de moins. La comparaison combine format et compression. Le plan project_parquet ne lit que traffic_volume dans ReadSchema. Dans filter_parquet, PushedFilters inclut le seuil. Cela ne quantifie pas les blocs effectivement évités.

**Cache.** La première action passe de 173,0 à 235,9 ms avec cache et 194,7 ms avec persist. Les trois suivantes ensemble coûtent 476,3, 302,8 et 315,0 ms respectivement. Le stockage médian est de 19 992 octets en cache et 15 424 en persist. Éviter le remplissage pour une seule lecture. La variabilité du persist rend son avantage moins certain.

**Jointure.** BroadcastHashJoin ramène la lecture de shuffle de 276 706 à 540 octets et les tâches de 22 à 14. L'agrégation finale garde un échange. Construire et diffuser la table a aussi un coût. Les durées se recouvrent et les compteurs ne permettent pas d'isoler ce coût. Conserver SortMergeJoin comme référence locale sans imposer la diffusion.

## Partitions, plans et observabilité

| Partitions demandées sans AQE | 2 | 4 | 8 | 16 | 32 | 200 |
|---|---:|---:|---:|---:|---:|---:|
| Agrégation, ms | 83,1 | 86,9 | **78,7** | 113,3 | 155,1 | 515,6 |
| Jointure triée, ms | 198,7 | **174,1** | 178,9 | 205,9 | 331,6 | 1 293,2 |

L'écart de 2,7 % entre quatre et huit partitions pour la jointure est petit face aux plages 161,4–196,4 et 144,4–192,2 ms. À 200, les 204 et 406 tâches multiplient les coûts d'ordonnancement sur quatre cœurs. Dans la série AQE distincte à 32, AQEShuffleRead coalesced ramène le dernier stage de 32 à une tâche et les totaux de 36 à 5 et de 70 à 8. Le tri-fusion reste visible. Le réglage proposé à huit avec AQE reste un point de départ, sans prétendre avoir testé toutes les combinaisons.

Les quatre partitions sources contiennent entre 9 938 et 10 260 lignes. La mesure par partition coûte 106,2 ms. Coalesce donne 20 505 et 20 070 lignes en 114,1 ms (+7,5 %). Repartition équilibre à une ligne près en 167,9 ms (+58,1 %) avec 191 751 octets de shuffle lus. Garder ici la répartition initiale.

Les événements donnent 229 exécutions SQL sur l'application complète. Les 168 actions mesurées cumulent 321 jobs, 429 stages et 3 846 tâches sans spill mémoire ou disque signalé. Les temps GC et exécuteur sont cumulés par tâche et peuvent se chevaucher. Ils ne représentent pas une durée murale. Voir le [guide UI](DEMO_GUIDE.md).

**Fenêtre globale.** Le [plan features](../results/optimization/plans/features.txt) montre Exchange SinglePartition, tri temporel et Window. Médiane 554,1 ms [337,8–647,1]. Le compteur unique impose ici une chronologie commune pour retrouver les heures précédentes. Répartir arbitrairement par jour couperait les historiques à minuit. Avec plusieurs capteurs indépendants, partitionner par sensor_id puis ordonner par date_time, compléter la grille horaire et joindre sur capteur et heure. Contrôler trous, doublons, décalages à 168 h, labels et parité avant migration. Le capteur le plus chargé pourrait encore limiter le parallélisme.

## Charge locale

| Entrées logiques | Filtre, ms | Agrégation, ms | Jointure diffusée, ms |
|---|---:|---:|---:|
| 40 575 originales | 98,0 | 150,4 | 160,7 |
| 405 750 répliquées | 99,4 | 154,0 | 195,1 |
| 2 028 750 répliquées | 85,3 | 201,5 | 176,1 |
| 4 057 500 répliquées | 71,0 | 310,2 | 202,8 |

À ×100, l'agrégation traite environ 13,1 millions de lignes logiques/s, avec une plage de 270,2 à 1 373,6 ms et un écart-type de 511,0 ms. La jointure varie de 158,9 à 396,0 ms. Le filtre [61,1–162,0] intervient avant Generate dans le flux physique. Seules les lignes retenues sont multipliées. Le débit apparent du filtre surestime donc le débit de lecture réel. Les données sur disque et la cardinalité des clés restent presque constantes. Ces essais sur une seule machine ne mesurent ni réseau inter-nœuds, ni accélération par ajout de cœurs, ni charge de capteurs indépendants.

## Streaming et soutenance

Les neuf essais donnent chacun 48 prévisions identiques et 9 alertes. Les temps sont en secondes. Le débit est en prévisions/s.

| Taille | Lots | Inférence | Callback | Trigger réel | Attente | Publication → résultat [min–max des médianes] | Actif / mural |
|---|---:|---:|---:|---:|---:|---:|---:|
| 4 | 12 | 2,19 | 2,24 | 2,42 | 7,38 | 9,59 [6,69–15,44] | 1,76 / 1,64 |
| 12 | 4 | 1,99 | 2,11 | 2,38 | 0,61 | 2,76 [2,00–4,38] | 5,48 / 3,75 |
| 24 | 2 | 2,05 | 2,09 | 2,22 | 0,28 | 2,41 [2,37–3,50] | 11,50 / 5,32 |

À quatre lignes par seconde, les petits lots s'accumulent. Avec 24, le délai mesuré gagne 0,35 s face à 12 mais la publication attend six secondes entre fichiers au lieu de trois. **La constitution du lot est exclue.** En drainage séparé, les pics de lignes d'état fixes sont 3, 6 et 10, les glissants 13, 21 et 33. Les états finaux gardent 2 et 8 lignes. Un lot plus gros réduit les occasions d'observer la progression.

Retenir **12 observations** pour quatre mises à jour visibles. La configuration mesurée concerne la prévision seule avec publication toutes les 3 s et trigger de 1 s. Pour les trois requêtes en direct, garder par prudence la cadence de démonstration de phase 6 (15 s, période 12 s). Cette combinaison avec 12 observations reste une proposition de soutenance, sans mesure simultanée en phase 7.

## Contrat de lecture Spark Performance v1

Lire uniquement les fichiers UTF-8 de results/optimization, sans JVM ni accès aux journaux locaux. Exiger benchmark_summary.version égal à 1. Les clés techniques restent en anglais. Les CSV ont un en-tête, séparateur virgule, décimales avec point. Traiter les champs vides comme absents. Dates ISO 8601 avec décalage, durées en ms, tailles en octets. Ignorer les champs supplémentaires.

| Source | Clés et usage |
|---|---|
| benchmark_summary.json | environment pour la machine et le démarrage, measurements[case] pour repetitions, median_ms, min_ms, max_ms, sd_ms. rows et rows_s facultatifs pour les totaux dérivés. |
| benchmark_results.csv | id unique, case et iteration. Filtrer status=ok et iteration de 1 à 3. build_ms distinct de ms. result est une empreinte, matched et volume sont des contrôles. plan est relatif au répertoire des rapports. |
| spark_metrics.json | groups[id] pour jobs, stages, tasks, stage_tasks, shuffle_read, shuffle_write, spill_memory, spill_disk, gc_ms et executor_ms. Écarter setup des mesures. |
| storage_comparison.json | bytes par répétition, codec par format, exact_round_trip et times par cas. |
| scalability_results.csv | Une ligne par case de forme scale_op_facteur. Trier par rows numérique et signaler les facteurs supérieurs à 1 comme synthétiques. |
| optimization_recommendations.json | Par famille, reference, fastest et speedups[case]. fastest indique la médiane minimale observée. Afficher aussi les ralentissements. |
| streaming_benchmark.json | identical, runs indexés par (size, round), state.fixed et state.sliding par batch. summary par size avec median, min, max, sd pour chaque indicateur. Séparer latency_ms, trigger_ms, active_rows_s et wall_rows_s. |

En cas de version inconnue, de famille incomplète, de durée invalide ou d'équivalence non confirmée, afficher « comparaison indisponible » et suspendre le classement concerné. Ne pas remplacer une valeur absente par zéro. Les PNG et les plans sont des compléments statiques. N'ouvrir que les plans locaux attendus sous plans/.
