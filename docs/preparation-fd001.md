# Étape 6 — Diagnostic de qualité FD001

Le diagnostic lit les trois tables Hive `cmapss_raw.fd001_train`, `cmapss_raw.fd001_test` et `cmapss_raw.fd001_rul` avec Spark SQL. Il contrôle les volumes, les valeurs nulles ou non finies, les doublons sur la paire moteur-cycle et la continuité des cycles à partir de 1. Pour la RUL de test, il vérifie l’unicité des moteurs, l’absence de valeurs négatives et la correspondance des identifiants avec la table de test. Les tables brutes sont consultées en lecture seule.

## Exécution sur Windows

Depuis PowerShell à la racine du dépôt, après l’ingestion de FD001 et avec le metastore Hive actif :

```powershell
docker compose run --rm spark /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1g /opt/project/spark/prepare_fd001.py --check-only
```

Résultat attendu : 20 631 lignes d’entraînement, 13 096 lignes de test, 100 lignes RUL et zéro anomalie. Le message `FD001 quality diagnostic passed.` indique un code de sortie 0. En cas d’anomalie, le script affiche le contrôle concerné et renvoie le code 1. Aucune correction automatique n’est appliquée.

## Vérification dans le cloud

Le diagnostic a réussi sur les tables Hive de validation, alimentées par des données simulées aux dimensions de FD001. Les trois volumes attendus et la correspondance entre les moteurs de test et les valeurs RUL ont été confirmés. La validation sur les fichiers NASA est à effectuer sur le poste Windows.

Un second essai dans Spark a confirmé la détection de valeurs nulles, de NaN et des deux infinis, ainsi que d’une clé dupliquée et de séquences de cycles incomplètes.
