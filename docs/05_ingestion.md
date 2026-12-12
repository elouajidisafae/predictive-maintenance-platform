# Étape 5 — Ingestion des quatre jeux NASA

Sur une nouvelle installation, suivre le parcours FD001 puis le bloc paramétré pour chaque autre jeu. Le transfert utilise `-put -f` et peut remplacer une copie HDFS. Pour un environnement alimenté, vérifier directement le catalogue et les chemins sans relancer le transfert.

```powershell
docker compose exec -T namenode hdfs dfs -ls /data/raw/cmapss
docker compose exec -T hive-server beeline -u jdbc:hive2://localhost:10000/default -n hive -e "SHOW TABLES IN cmapss_raw;"
```

Les quatre sous-répertoires correspondent aux quatre préfixes des tables. Chaque jeu fournit `train`, `test` et `rul`. Une ligne supplémentaire par fichier peut indiquer la présence d’un en-tête dans HDFS. Lors du premier contrôle Spark, le paramètre Hive de saut de ligne n’a pas suffi. Le [script de transfert](../scripts/05_ingestion/upload_fd001.ps1) enlève donc l’en-tête de la copie à charger et vérifie le contenu transféré.

Les fichiers d’entrée et leurs contrôles sont décrits dans [l’étape 4](04_exploration.md).

## Conversion TXT vers CSV

Depuis PowerShell, à la racine du dépôt :

```powershell
python .\scripts\05_ingestion\convert_fd001.py --raw-dir .\data\raw --output-dir .\data\staging
```

Le script valide les trois fichiers TXT avant de générer les CSV en UTF-8, avec une virgule comme séparateur et une ligne d’en-tête. Les fichiers contiennent respectivement 20 631 lignes de données pour `train_FD001.csv`, 13 096 pour `test_FD001.csv` et 100 pour `RUL_FD001.csv`. Les mesures conservent leur représentation d’origine. Le CSV RUL associe chaque valeur à son `engine_id`, de 1 à 100.

Le script remplace les CSV du même nom en cas de nouvelle exécution. Les fichiers TXT sont lus uniquement. Le chargement dans HDFS et Hive est une opération distincte.

## Chargement des CSV dans HDFS

Depuis PowerShell, à la racine du dépôt, après la conversion CSV et avec Docker Desktop ouvert :

```powershell
docker compose up -d --wait --wait-timeout 180 namenode datanode
.\scripts\05_ingestion\upload_fd001.ps1
docker compose exec -T namenode hdfs dfs -ls -R /data/raw/cmapss/fd001
```

Le script compare l’empreinte SHA-256 de chaque CSV local à celle de sa copie dans le conteneur. Il retire ensuite l’en-tête de la copie temporaire, charge les lignes de données dans `/data/raw/cmapss/fd001` et vérifie leur empreinte après relecture dans HDFS. Les CSV de `data/staging/` conservent leurs en-têtes. Le résultat attendu est `FD001 HDFS upload completed.` et un CSV dans chacun des sous-dossiers `train/`, `test/` et `rul/`. Une relance remplace les fichiers du même nom dans ces sous-dossiers. Les fichiers éventuellement chargés auparavant à la racine de `fd001/` restent disponibles.

## Tables externes Hive et contrôle Spark SQL

Chaque table externe pointe vers le sous-dossier HDFS de son fichier. Les colonnes des cycles, des identifiants moteur et de la RUL sont des entiers. Les réglages et mesures sont de type `DOUBLE`.

Après le chargement, exécuter le SQL via HiveServer2 et lancer le contrôle Spark depuis PowerShell :

```powershell
docker compose up -d --wait --wait-timeout 300 hive-server
Get-Content -Raw .\scripts\05_ingestion\create_fd001_tables.sql |
    docker compose exec -T hive-server beeline -u jdbc:hive2://localhost:10000/default -n hive -f /dev/stdin

docker compose run --build --rm spark /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1g /opt/project/scripts/05_ingestion/check_fd001_tables.py
```

Spark vérifie dans le metastore les tables `cmapss_raw.fd001_train`, `cmapss_raw.fd001_test` et `cmapss_raw.fd001_rul`. Le contrôle attend respectivement 20 631, 13 096 et 100 lignes de données ainsi que les identifiants moteur de 1 à 100 dans chaque table.

Validation sur des données simulées aux dimensions de FD001. Beeline a créé les tables et lu un premier cycle. Spark a confirmé les trois nombres de lignes et les 100 identifiants dans chaque table.

## Reproduire l’ingestion pour les autres sous-ensembles

Le suffixe `fd001` des scripts historiques est conservé pour les commandes existantes. Le paramètre `--dataset` ou `-Dataset` sélectionne les fichiers et les chemins propres à chaque sous-ensemble.

Depuis PowerShell, démarrer HiveServer2 et exécuter le parcours pour un sous-ensemble à la fois. Arrêter les commandes en cas d’erreur.

```powershell
docker compose up -d --wait --wait-timeout 300 hive-server
$dataset = 'FD002'
python .\scripts\05_ingestion\convert_fd001.py --dataset $dataset --raw-dir .\data\raw --output-dir .\data\staging
.\scripts\05_ingestion\upload_fd001.ps1 -Dataset $dataset
.\scripts\05_ingestion\register_cmapss_tables.ps1 -Dataset $dataset
docker compose run --build --rm spark /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1g /opt/project/scripts/05_ingestion/check_fd001_tables.py --dataset $dataset
```

Reprendre le bloc avec FD003 puis FD004. Les tables portent le préfixe du sous-ensemble dans `cmapss_raw`. Spark vérifie les nombres de lignes et les identifiants de chaque table. [Compteurs attendus](04_exploration.md)
