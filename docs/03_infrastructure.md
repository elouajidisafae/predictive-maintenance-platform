# Étape 3 — Infrastructure et architecture

Le projet utilise Windows 11 et PowerShell pour le développement, avec Docker Compose et des conteneurs Linux. Power BI Desktop s'exécute sous Windows.

## Pipeline batch

Les fichiers NASA C-MAPSS (FD001 en premier) sont convertis en CSV et chargés dans HDFS. Hive organise les tables. PySpark et Spark SQL préparent les données, puis Spark ML produit les prédictions de risque de panne et de durée de vie restante. Les résultats sont stockés dans Hive et exportés via JDBC vers PostgreSQL pour Power BI. Les benchmarks comparent Avro, ORC et Parquet pour le stockage, puis Parquet et HBase pour les accès ciblés. ZooKeeper intervient avec HBase.

## Organisation du dépôt

| Chemin | Rôle |
| --- | --- |
| `compose.yaml` | Configuration des services Docker Compose |
| `docker/` | Images et configuration des services |
| `data/raw/`, `data/staging/` | Fichiers locaux de travail, ignorés par Git |
| `scripts/` | Scripts et SQL regroupés par étape du projet |
| `powerbi/`, `tests/`, `docs/` | Rapports, tests et documentation |

Suivre les sections dans l’ordre. Les tests HDFS et Hive écrivent des données de contrôle et remplacent les précédentes. Pour inspecter un poste existant après configuration de `.env`, utiliser uniquement ces commandes.

```powershell
docker compose --profile "*" config --quiet
docker compose --profile "*" ps -a
docker compose exec -T namenode hdfs dfsadmin -report -live
docker compose exec -T hive-server beeline -u jdbc:hive2://localhost:10000/default -n hive -e "SHOW DATABASES;"
```

Le profil Spark exécute des jobs ponctuels. Un conteneur Spark absent après une commande avec `--rm` est normal. En cas de démarrage incomplet, consulter `docker compose logs --tail 60 hive-metastore hive-server` et vérifier le DataNode avant de lancer une écriture. Les volumes locaux et le facteur de réplication 1 rendent cette installation adaptée à la démonstration sur un poste unique.

## PostgreSQL

À la première initialisation du volume PostgreSQL 16, [le script Docker](../docker/postgres/init/01-create-databases.sql) crée `hive_metastore` et `maintenance_reporting`. Le catalogue Hive utilise la première. Pour les résultats ML, [le script SQL de l’étape ML](../scripts/ml/sql/create_postgres_tables.sql) crée ensuite `predictive_maintenance`. C’est cette troisième base qu’il faut interroger pour les prédictions. Les services communiquent via `postgres:5432`. Conserver le mot de passe associé au volume existant.

Depuis PowerShell, créer le fichier local `.env` s'il manque.

```powershell
if (-not (Test-Path -LiteralPath .env)) {
    "POSTGRES_PASSWORD=$([guid]::NewGuid().ToString('N'))" |
        Set-Content -LiteralPath .env -Encoding ascii
}
docker compose config --quiet
docker compose up -d --build --wait postgres
docker compose exec postgres psql -U maintenance_admin -d postgres -c "SELECT datname FROM pg_database WHERE datname IN ('hive_metastore', 'maintenance_reporting') ORDER BY datname;"
```

Le fichier `.env` contient le mot de passe local et est ignoré par Git.

## HDFS

Hadoop 3.4.2 utilise un NameNode pour les métadonnées et un DataNode pour les blocs. Chaque service a son propre volume persistant. Le facteur de réplication est de 1 pour cet environnement de développement à un seul DataNode. Hive et Spark pourront joindre HDFS via `hdfs://namenode:8020` sur le réseau Compose.

Depuis PowerShell, démarrer HDFS et vérifier la lecture d'un fichier écrit dans le cluster.

```powershell
docker compose config --quiet
docker compose up -d --build --wait --wait-timeout 180 namenode datanode
docker compose ps namenode datanode
docker compose exec -T namenode hdfs dfsadmin -report -live
docker compose exec -T namenode timeout 75 hdfs dfsadmin -safemode wait
docker compose exec -T namenode bash -ec 'echo maintenance-hdfs-ok | hdfs dfs -put -f - /maintenance-smoke.txt'
docker compose exec -T namenode hdfs dfs -cat /maintenance-smoke.txt
```

Les deux services doivent afficher `healthy`, le rapport doit lister un DataNode actif et la dernière commande doit afficher `maintenance-hdfs-ok`.

## Hive

Hive 4.0.1 utilise deux services Compose. `hive-metastore` initialise et utilise la base PostgreSQL `hive_metastore`. `hive-server` accepte les requêtes SQL via HiveServer2. Au démarrage, le metastore prépare les répertoires HDFS avec le compte `hadoop` du cluster de développement. Les tables sont stockées sous `/warehouse/tablespace`. Le sondage des notifications Hive est désactivé pour ce pipeline batch de développement.

Depuis PowerShell, avec le fichier local `.env` déjà configuré pour PostgreSQL :

```powershell
docker compose config --quiet
docker compose up -d --build --wait --wait-timeout 300 hive-server
docker compose ps hive-metastore hive-server
docker compose exec -T hive-server beeline -u jdbc:hive2://localhost:10000/default -n hive -e 'SHOW DATABASES'
```

Les deux services doivent afficher `healthy` et la requête doit afficher la base Hive `default`. Pour vérifier aussi le stockage, crée une table de test dédiée, charge un fichier, puis relis-le depuis Hive et HDFS.

```powershell
docker compose exec -T hive-server bash -ec 'echo maintenance-hive-ok > /tmp/maintenance-hive-smoke.txt'
$query = @'
CREATE EXTERNAL TABLE IF NOT EXISTS maintenance_hive_smoke (message STRING)
STORED AS TEXTFILE LOCATION '/warehouse/tablespace/external/hive/maintenance_hive_smoke';
LOAD DATA LOCAL INPATH '/tmp/maintenance-hive-smoke.txt' OVERWRITE INTO TABLE maintenance_hive_smoke;
SELECT message FROM maintenance_hive_smoke;
'@
docker compose exec -T hive-server beeline -u jdbc:hive2://localhost:10000/default -n hive -e $query
docker compose exec -T namenode hdfs dfs -cat /warehouse/tablespace/external/hive/maintenance_hive_smoke/maintenance-hive-smoke.txt
```

La requête et la lecture HDFS doivent toutes deux afficher `maintenance-hive-ok`.

## Spark en mode local

Le service Compose `spark` lance un job PySpark avec Spark 4.0.1 en mode `local[2]`. Le test lit le fichier HDFS créé à l'étape Hive et vérifie qu'il contient une seule ligne, `maintenance-hive-ok`. Spark rejoint HDFS sur le réseau Compose. Le conteneur se ferme après le job.

Depuis PowerShell, après avoir réussi le test d'écriture Hive ci-dessus :

```powershell
docker compose config --quiet
docker compose run --build --rm spark
```

Le conteneur doit finir avec le code 0 et afficher `Spark read from HDFS: maintenance-hive-ok`. Ce test lit le fichier via son URI HDFS. Le test suivant vérifie l'accès aux tables par le metastore Hive.

### Lecture d'une table Hive avec Spark SQL

L'image Spark embarque les bibliothèques du client Hive 4.0.1. Le catalogue Hive utilise le metastore distant `thrift://hive-metastore:9083`.

Depuis PowerShell, après avoir créé `default.maintenance_hive_smoke` avec le test Hive :

```powershell
docker compose up -d --wait --wait-timeout 300 hive-metastore
docker compose run --build --rm spark /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1g /opt/project/scripts/03_infrastructure/check_hive.py
```

Le job doit finir avec le code 0 et afficher `Spark SQL read from Hive: maintenance-hive-ok`.

## HBase et ZooKeeper

HBase 2.6.4 utilise ZooKeeper 3.9.4 pour la coordination et stocke ses données dans `hdfs://namenode:8020/hbase`. Le profil Compose `hbase` active les deux services. Le master, le serveur de régions et l’API REST partagent un conteneur dans cet environnement de développement. Le port REST 8080 est accessible sur le réseau Compose.

Depuis PowerShell à la racine du projet, avec le fichier `.env` habituel :

```powershell
docker compose --profile hbase config --quiet
docker compose up -d --build --wait --wait-timeout 300 hbase
docker compose ps zookeeper hbase
```

La commande démarre aussi ZooKeeper et HDFS. Les services ZooKeeper et HBase doivent afficher `healthy`. Pour vérifier une écriture et une lecture réelles dans une table dédiée :

```powershell
$table = 'smoke_' + [guid]::NewGuid().ToString('N')
@"
create '$table', 'd'
put '$table', 'engine_1', 'd:message', 'maintenance-hbase-ok'
get '$table', 'engine_1', 'd:message'
disable '$table'
drop '$table'
exit
"@ | docker compose exec -T hbase hbase shell -n
```

La lecture doit afficher `maintenance-hbase-ok`. Le script supprime ensuite sa table temporaire. En cas d’échec du démarrage, consulter `docker compose logs --tail 100 zookeeper hbase`.


### Validation sous Windows

ZooKeeper et HBase ont démarré avec l’état `healthy`. La commande `get` de la table temporaire a renvoyé `maintenance-hbase-ok`.

Deux erreurs ont été corrigées pendant les essais. Le code de sortie 127 avec `bash\r` venait des fins de ligne Windows dans `start.sh`. Git conserve désormais les fins de ligne LF pour les scripts Bash. Le code de sortie 1 venait de l’absence de `hbase-webapps/rest` dans l’image. Le Dockerfile extrait désormais l’archive HBase complète après vérification de son empreinte SHA-512.
