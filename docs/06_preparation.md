# Étape 6 — Diagnostic et préparation Parquet de FD001 à FD004

La préparation isole la lecture des CSV de la suite du pipeline. Les tables typées sont réutilisées par les benchmarks et les calculs de fenêtres. Le [comparatif des formats](resultats-benchmarks/README.md) justifie le maintien de Parquet.

Sur un poste alimenté, contrôler les tables et les emplacements avant toute écriture.

```powershell
docker compose exec -T hive-server beeline -u jdbc:hive2://localhost:10000/default -n hive -e "SHOW TABLES IN cmapss_prepared;"
docker compose exec -T namenode hdfs dfs -ls /data/prepared/cmapss
```

Attendre trois tables par jeu et quatre répertoires. Ces listes vérifient la présence des sorties. La comparaison intégrale est faite lors de l’écriture. Si le diagnostic échoue, contrôler d’abord le jeu, les lignes brutes et les identifiants RUL. Ne pas dédupliquer ou imputer automatiquement les données NASA.

Le diagnostic lit les trois tables Hive `cmapss_raw.fd001_train`, `cmapss_raw.fd001_test` et `cmapss_raw.fd001_rul` avec Spark SQL. Il contrôle les volumes, les valeurs nulles ou non finies, les doublons sur la paire moteur-cycle et la continuité des cycles à partir de 1. Pour la RUL de test, il vérifie l’unicité des moteurs, l’absence de valeurs négatives et la correspondance des identifiants avec la table de test. Les tables brutes sont consultées en lecture seule.

## Exécution sur Windows

Depuis PowerShell à la racine du dépôt, après l’ingestion de FD001 et avec le metastore Hive actif :

```powershell
docker compose run --rm spark /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1g /opt/project/scripts/06_preparation/prepare_fd001.py --check-only
```

Résultat attendu : 20 631 lignes d’entraînement, 13 096 lignes de test, 100 lignes RUL et zéro anomalie. Le message `FD001 quality diagnostic passed.` indique un code de sortie 0. En cas d’anomalie, le script affiche le contrôle concerné et renvoie le code 1. Aucune correction automatique n’est appliquée.

## Vérification sur données simulées

Le diagnostic a réussi sur les tables Hive de validation, alimentées par des données simulées aux dimensions de FD001. Les trois volumes attendus et la correspondance entre les moteurs de test et les valeurs RUL ont été confirmés. Le diagnostic a ensuite réussi sur les fichiers NASA sous Windows. Les volumes observés étaient de 20 631, 13 096 et 100 lignes, avec zéro doublon, cycle discontinu, valeur RUL négative ou écart entre les identifiants du test et de la table RUL.

Un second essai dans Spark a confirmé la détection de valeurs nulles, de NaN et des deux infinis, ainsi que d’une clé dupliquée et de séquences de cycles incomplètes.

## Écriture des tables préparées

Le diagnostic sur FD001 a confirmé que toutes les lignes peuvent être conservées. Le mode `--write-prepared` répète les contrôles avant l’écriture. Il enregistre les données en Parquet dans HDFS sous `/data/prepared/cmapss/fd001` et dans les tables `cmapss_prepared.fd001_train`, `cmapss_prepared.fd001_test` et `cmapss_prepared.fd001_rul`. Les cibles destinées à l’apprentissage seront construites à l’étape 10.

Depuis PowerShell, avec les tables brutes disponibles, créer le répertoire de sortie et en donner l’accès au compte Spark du conteneur.

```powershell
docker compose up -d --wait --wait-timeout 300 hive-metastore
docker compose exec -T namenode timeout 75 hdfs dfsadmin -safemode wait
docker compose exec -T namenode hdfs dfs -mkdir -p /data/prepared/cmapss/fd001
docker compose exec -T namenode hdfs dfs -chown spark /data/prepared/cmapss/fd001
docker compose run --rm spark /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1g /opt/project/scripts/06_preparation/prepare_fd001.py --write-prepared
```

Le job relit chacune des tables Parquet et compare ses lignes à celles de la table brute dans les deux sens, doublons compris. Il attend 20 631 lignes d’entraînement, 13 096 lignes de test et 100 lignes RUL. Une relance remplace le contenu des trois tables préparées. Le message final `FD001 prepared tables validation passed.` confirme l’ensemble des écritures et des comparaisons. Les tables brutes restent en lecture seule.

Dans l’environnement de validation, deux exécutions consécutives sur des données simulées aux dimensions de FD001 ont produit les mêmes lignes dans les trois tables, sans doublons supplémentaires. Les fichiers Parquet ont été vérifiés dans HDFS avec un facteur de réplication de 1. Le mode `--check-only` a également réussi après les deux écritures. L’écriture sur les données NASA reste à valider sur Windows.

## Préparer FD002, FD003 et FD004

Après validation de l’ingestion du sous-ensemble, appliquer les mêmes contrôles puis écrire ses tables préparées. Les chemins HDFS utilisent le nom du sous-ensemble en minuscules.

```powershell
$dataset = 'FD002'
$preparedDir = "/data/prepared/cmapss/$($dataset.ToLowerInvariant())"
docker compose exec -T namenode hdfs dfs -mkdir -p $preparedDir
docker compose exec -T namenode hdfs dfs -chown spark $preparedDir
docker compose run --rm spark /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1g /opt/project/scripts/06_preparation/prepare_fd001.py --dataset $dataset --write-prepared
```

Répéter pour FD003 et FD004 avant d’exécuter le [benchmark](07_benchmark_stockage.md). Chaque exécution écrit uniquement les trois tables du sous-ensemble choisi dans `cmapss_prepared` et vérifie leur contenu.

## Résultats sur les fichiers NASA

| Sous-ensemble | Lignes train | Lignes test | Lignes RUL |
|---|---:|---:|---:|
| FD001 | 20 631 | 13 096 | 100 |
| FD002 | 53 759 | 33 991 | 259 |
| FD003 | 24 720 | 16 596 | 100 |
| FD004 | 61 249 | 41 214 | 248 |

Les fichiers TXT ont été validés puis convertis en CSV. Le script de chargement compare les empreintes SHA-256 après la copie dans HDFS, puis les jobs Spark vérifient les tables Hive et relisent les fichiers Parquet. Les journaux Windows FD001 à FD003 ont été examinés. La réussite de FD004 a été confirmée par l’utilisatrice et les nombres de lignes indiqués pour ce sous-ensemble sont les volumes de référence du validateur.
