# Livraison académique · FlowPulse AI

Validation du mercredi 16 décembre 2026. Voir la [traçabilité des exigences](REQUIREMENTS_TRACEABILITY.md) et le [guide de démonstration](DEMO_GUIDE.md).

## Contenu

- [ ] Remettre le code complet de src, app et scripts, les ressources graphiques, la configuration locale Streamlit, requirements.txt, pytest.ini, test_environment.py et les tests.
- [ ] Inclure les sept notebooks, le README, les guides techniques et les résultats d’ingestion, d’exploration, de ML, de classification, d’optimisation et de démonstration. Vérifier l’attribution UCI et la licence CC BY 4.0.
- [ ] Pour éviter un réentraînement, choisir la variante préparée avec le PipelineModel, son manifeste avec empreinte SHA-256 et les Parquet. Silver alimente le rejeu. Le tableau de bord utilise aussi les prédictions Gold et l’autocorrélation. Bronze et les autres tables Gold sont reproductibles et servent aux contrôles.
- [ ] Préparer séparément le rapport détaillé demandé par la professeure. Il reste à rédiger et à joindre avant toute remise. La procédure ne soumet rien.

## Créer les archives hors du projet

Depuis la racine, après les contrôles. Chaque commande refuse de remplacer une archive. Conserver les fichiers temporaires dans un espace privé durable avant redémarrage.

```bash
.venv/bin/python -m scripts.check_release
dest=$(mktemp -d /tmp/flowpulse-XXXXXXXX)
.venv/bin/python -m scripts.package_delivery "$dest/sources.zip"
.venv/bin/python -m scripts.package_delivery "$dest/prepare.zip" --prepared
du -h "$dest"/*.zip
sha256sum "$dest"/*.zip
.venv/bin/python -m zipfile -l "$dest/prepare.zip"
```

Prévoir environ 4 à 6 Mio pour la version sources avec rapports et captures et 10 à 11 Mio pour la version préparée. Le script annonce la taille exacte, contrôle l’intégrité ZIP et filtre les chemins et identifiants sensibles. Examiner aussi la liste avant remise. La version préparée est réservée à la livraison locale.

Exclure les supports privés, secrets, Zone.Identifier, environnements, caches, données synthétiques, journaux, sessions, résultats bruts de streaming et checkpoints. Ne pas inclure les archives dans le dépôt public. Le modèle et les données originales restent locaux. Les données préparées sont dérivées du jeu UCI cité dans le README.

## Vérifier dans une copie séparée

- [ ] Extraire une seule variante dans un dossier vide. Préparer Java 17, Python 3.11 et les dépendances selon le [README](../README.md).
- [ ] Avec la variante préparée, lancer scripts.check_release puis le lancement rapide. Pour les tests, ajouter scripts.download et générer la session auditée avec src.streaming.demo puis src.streaming.monitoring. Avec les sources, suivre toute la procédure 1. Ne jamais écraser les preuves de l’installation principale.
- [ ] Contrôler les sept notebooks et lancer la suite complète après préparation des artefacts. Les rapports v1 suffisent pour comparer les performances. Les événements nécessaires au History Server restent sur la machine d’origine.
- [ ] Avant soutenance, vérifier le serveur local, l’URL du pilote, les sept vues et la présence d’une session terminée de secours. Attendre la fin d’un traitement Spark avant le suivant.
- [ ] Présenter les résultats du test chronologique séparément des erreurs du court rejeu. Rappeler les limites du compteur unique, du proxy de charge et des essais sur une seule machine.

## Vérifications de phase 9

Sur l’installation existante, 47 tests réussis, sept notebooks exécutés, 37 986 cibles et huit décalages contrôlés. Le notebook 01 inspecte les couches déjà préparées. Les pages ont été chargées sous Chrome Windows à 1 536 × 1 024 et 820 × 1 024. Le rejeu isolé de quatre lots a donné 48 observations, 48 prévisions, neuf alertes, 45 évaluations et 15 fenêtres fixes et 47 glissantes. Écart maximal nul sur les 46 origines communes avec Gold. Un avertissement de maintenance StateStore est apparu après l’arrêt du contexte Spark. Les sorties ont été relues et le processus a renvoyé zéro.

Le contrôle des dépendances a été effectué avec uv pip check. Les fichiers appris, couches et résultats historiques contrôlés sont identiques. Seuls les deux manifestes ont reçu le champ model_sha256. L’installation vierge, l’entraînement, la reconstruction des couches et les campagnes de performance sont documentés et n’ont pas été exécutés durant cette phase.
