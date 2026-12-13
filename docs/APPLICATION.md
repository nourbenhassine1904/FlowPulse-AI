# FlowPulse AI · Application locale

**Observe. Predict. Anticipate.** Le tableau de bord explore le capteur ATR 301 sur l’I-94 ouest. Il sépare les observations historiques, les prévisions évaluées et le rejeu de fichiers. Aucun flux routier externe n’est connecté.

## Démarrer dans Ubuntu WSL2

Ouvrir un terminal à la racine du projet. Conserver la distribution WSL en marche.

```bash
.venv/bin/python -m streamlit run app/main.py
```

Dans Chrome sous Windows, ouvrir [localhost:8501](http://localhost:8501) après le message de démarrage. Le transfert localhost de WSL doit être disponible. L’adresse de boucle locale [127.0.0.1:8501](http://127.0.0.1:8501) est aussi utilisable. Vérifier [la santé du serveur](http://localhost:8501/_stcore/health) si la page ne s’affiche pas. En cas de conflit, ajouter `--server.port 8502` puis adapter l’URL. Conserver la liaison locale et ne pas ouvrir de port public. Arrêter Streamlit avec Ctrl+C. Le chargement automatique des changements de code est désactivé, redémarrer après une modification des modules.

Dans un second terminal à la racine, lancer le rejeu autonome.

```bash
.venv/bin/python -m scripts.demo_live
```

Le programme réserve un verrou dédié à la démo, crée une session demo8_* inédite et initialise 48 observations avec leur historique de chauffe. Une seule JVM exécute les trois requêtes. La publication commence lorsque les trois sont actives. Après drainage, le programme demande l’arrêt du moteur et libère le verrou. Ne pas lancer simultanément un autre moteur ou la suite de tests Spark. Pour une interruption anticipée, depuis un autre terminal, remplacer NOM par l’identifiant affiché et exécuter `.venv/bin/python -m src.streaming.engine NOM --stop`. Une publication en cours peut finir. Conserver les fichiers et checkpoints. La [procédure manuelle](DEMO_GUIDE.md) permet de reprendre le moteur si nécessaire.

Dans **Live Command Center**, sélectionner « Démo FlowPulse » avec l’heure de création correspondante. Actualiser manuellement si la session vient d’être créée. L’interrupteur active une lecture toutes les quatre secondes. Une session déjà terminée reste consultable sans Spark.

## Architecture et sources

| Page | Module et données | Interprétation |
|---|---|---|
| Overview | history.py · cleaning_summary, test_metrics, baseline_metrics, congestion_metrics | Les cartes utilisent le test complet. Le gain relatif compare les MAE à B4. |
| Traffic Analytics | history.py · data/silver et data/gold/analytics/autocorrelation | Les filtres sont combinés. Une météo sélectionnée suffit. Les associations multi-météo ne dédoublent pas les heures. Les autocorrélations train et la couverture globale restent fixes. |
| AI Forecasting | history.py · data/gold/predictions et results/ml | L’explorateur utilise target_time. Erreur signée = prévision − observation. Les modèles sont comparés sur validation. Les importances sont globales. |
| Live Command Center | operations.py et live.py · data/streaming | Lecture seule des lots publiés et de la progression. Aucune consultation des cibles Gold ou des fichiers futurs. |
| Congestion & Alerts | operations.py · results/congestion, prévisions Gold et alertes publiées | Simulation déterministe avec seuils train. Les alertes restent indicatives. |
| Spark Performance | system.py · results/optimization | [Contrat v1](MONITORING_OPTIMIZATION.md), durées, accélérations, dispersion, plans et limites. Le sélecteur donne accès à chaque famille de comparaison. |
| Data Quality & Architecture | system.py · results/data_quality, features/split_summary et application/validation | Grille horaire, anomalies, frontières temporelles et dernier contrôle enregistré. |

Le point d’entrée main.py pilote la navigation. components.py, charts.py et assets/ portent l’identité et les composants communs. Les rapports et Parquet préparés sont mis en cache par chemin, taille, dates de modification et de changement et inode, y compris pour chaque fichier Parquet interne. Les pages ne lancent aucun entraînement, benchmark ou processus Spark. Les artefacts absents ou non conformes sont signalés. Une installation ne contenant que les sources nécessite les données locales des phases précédentes.

## Exactitude du rejeu

Le lecteur prend un instantané des répertoires numériques à douze chiffres de committed/ contenant metrics.json. Les fichiers accepted, predictions, alerts et evaluations sont lus dans le même ensemble de lots. Les fichiers temporaires sont exclus. Les fenêtres Parquet sont limitées aux fichiers enregistrés dans _spark_metadata. Les trous temporels restent vides. Une prévision H+1 peut précéder l’observation de sa cible. L’évaluation n’apparaît qu’après réception de celle-ci.

« Active » signifie que le verrou exclusif du moteur est détenu. Hors verrou, la réception de toutes les observations attendues indique la fin des données, sans garantir que toutes les fenêtres ont été drainées. Un historique partiel est signalé comme interrompu et une session vide comme inactive. Le moteur ne fournit pas de diagnostic précis de la cause d’arrêt. Le watermark et les états suivent les événements Spark disponibles. La date de lecture est celle du système, distincte de l’horloge historique.

[Mesure isolée de phase 8](../results/application/replay.json) · 12 observations par fichier, intervalles de 15 s, période de 12 s, watermark de 2 h et un fichier maximum par trigger. Les quatre lots ont livré 48 prévisions, 9 alertes, 45 évaluations, 15 fenêtres fixes et 47 glissantes. Aucun rejet ou doublon détecté. MAE progressive finale 198,66 et RMSE 277,87 véh/h sur ces 45 évaluations. Les triggers de prévision ont duré 11,430, 5,606, 3,497 et 2,136 s. Le premier laisse peu de marge sur une machine plus chargée. L’attente avant traitement et le temps du callback ne mesurent pas le délai complet jusqu’au navigateur. Ces résultats sur un court rejeu sont distincts du test ML global.

## Validation

Versions utilisées dans .venv · Python 3.11, Streamlit 1.68.0, Plotly 7.2.0, Pandas 2.3.3, NumPy 1.26.4 et PyArrow 19.0.1. PyArrow 26.0.1 exigeait ici NumPy 2 et bloquait la lecture Parquet. La version compatible est fixée dans requirements.txt.

```bash
.venv/bin/python -m pytest tests/test_dashboard.py -q
.venv/bin/python -m pytest tests -q
```

Les tests nécessitent les artefacts locaux, y compris la session auditée de phase 6. Le fichier application/validation.json est un instantané des résultats des groupes de tests. La consultation de la page ne relance pas pytest. Les captures de démonstration montrent les données de l’installation locale. Ne pas diffuser de journaux, chemins personnels, sessions brutes ou checkpoints.

## Contrôle de fin de session

Les lignes de progression sont classées par instant Spark UTC puis numéro de lot et requête. Un identifiant de redémarrage ne donne aucun ordre temporel. Chaque flux de fenêtres doit avoir consommé le nombre attendu de lignes et enregistré un dernier lot sans entrée pour avancer le watermark. Le moteur peut encore être actif à ce stade. Une session terminée requiert en plus la libération du verrou et la réception complète des observations. Sans preuve suffisante, la vue reste prudente et indique un drainage non confirmé. Les fenêtres au-delà du watermark restent ouvertes. Les fichiers de sortie sont sélectionnés dans le journal de validation Parquet de Spark.
