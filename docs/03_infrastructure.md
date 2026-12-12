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

Le [diagnostic original des imports](../scripts/03_infrastructure/check_spark_imports.py) provient de `test_spark_imports.py` sur `feature/feature-engineering` à la révision `03e9f74`. Son contenu est inchangé. Ce diagnostic facultatif démarre une session Spark et importe SciPy, que le Dockerfile ne garantit pas. Il ne fait pas partie du démarrage normal.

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

## Étape 7A — Remise en service du 12 décembre 2026

HiveServer2 avait quitté avec le code 255 après 23 occurrences de `java.lang.OutOfMemoryError: Java heap space`. Docker indiquait `OOMKilled=false`. Le script `/opt/hive/bin/hive-config.sh` utilisait par défaut 256 Mio. Le déclencheur précis reste inconnu. Dans `compose.yaml`, seul `hive-server` reçoit maintenant `HADOOP_HEAPSIZE: "1024"` (JVM vérifiée avec `-Xmx1024m`). Ce plafond concerne le tas Java, pas toute la mémoire du conteneur.

La sonde Beeline conserve `SELECT 1` pour tester JDBC. L'intervalle passe de 15 à 60 s pour réduire les lancements de JVM, le délai maximal de 15 à 30 s et les tentatives de 20 à 5. La période initiale de 60 s absorbe les échecs de démarrage. La première sonde a échoué pendant cette période, puis quatre contrôles consécutifs ont réussi. Deux relevés Docker ont donné 583,6 puis 664,2 Mio pour HiveServer2. Aucun redémarrage ni nouvelle erreur mémoire pendant ce contrôle court. Recontrôler après plusieurs heures, l'ancien incident étant survenu après plus de deux heures.

### Application depuis la racine (déjà effectuée)

Recréer uniquement HiveServer2. Les conteneurs ZooKeeper et HBase arrêtés ont redémarré avec leur configuration existante. Aucun volume à supprimer. Pour une démonstration, passer directement aux contrôles.

```powershell
docker compose --profile "*" config --quiet
if ($LASTEXITCODE -ne 0) { throw 'Compose invalide' }
docker compose up -d --no-deps --no-build --force-recreate hive-server
if ($LASTEXITCODE -ne 0) { throw 'HiveServer2' }
docker compose --profile hbase up -d --no-recreate --no-build --wait --wait-timeout 300 zookeeper hbase
```

### Contrôles sans écriture métier

```powershell
docker compose --profile "*" ps --format "{{.Service}} {{.Status}}"
docker compose top hive-server | Select-String -AllMatches -Pattern '-Xmx\S+' | ForEach-Object {$_.Matches.Value}
docker inspect --format '{{.RestartCount}} {{.State.OOMKilled}} {{range .State.Health.Log}}{{println .End .ExitCode}}{{end}}' (docker compose ps -q hive-server)
docker compose --profile "*" stats --no-stream --format "{{.Name}} {{.MemUsage}}"
docker compose logs hive-server | Select-String 'OutOfMemoryError|GC overhead'
docker compose exec -T zookeeper zkServer.sh status
docker compose exec -T namenode curl -sS -o /dev/null -w "%{http_code}" -H 'Accept: application/json' http://hbase:8080/status/cluster
@("status 'simple'","list","exit") | docker compose exec -T hbase hbase shell -n
docker compose exec -T zookeeper zkCli.sh -server localhost:2181 ls /hbase/rs 2>&1 | Select-String '\[hbase,'
docker compose exec -T namenode hdfs fsck /data -list-corruptfileblocks
```

Les sept services sont `healthy`. L'inspection affiche le nombre de redémarrages, le témoin OOM puis les dates et codes des sondes (0 pour un succès). ZooKeeper fonctionne en mode standalone et enregistre le RegionServer sur 16020. Depuis le NameNode, REST répond HTTP 200. HBase indique un master actif, un serveur vivant, zéro mort et aucune table utilisateur. La racine HBase reste `hdfs://namenode:8020/hbase`. Aucun bloc corrompu détecté sous `/data`.

### Accès Hive et effectifs

Le contrôle Beeline lit une ligne par table, y compris la table de test (42 réponses, code 0). Les avertissements SLF4J et le répertoire utilisateur Beeline indisponible n'ont pas empêché les lectures.

```powershell
$tables = @'
SELECT d."NAME" || '.' || t."TBL_NAME" FROM "TBLS" t JOIN "DBS" d ON d."DB_ID"=t."DB_ID" WHERE d."NAME" LIKE 'cmapss%' OR t."TBL_NAME"='maintenance_hive_smoke';
'@ | docker compose exec -T postgres psql -XAt -U maintenance_admin -d hive_metastore
$sql = ($tables | ForEach-Object { "SELECT * FROM $_ LIMIT 1;" }) -join ' '
$rows = docker compose exec -T hive-server beeline --silent=true --showHeader=false --outputformat=tsv2 -u jdbc:hive2://localhost:10000/default -n hive -e $sql
"exit=$LASTEXITCODE rows=$($rows.Count)"
```

Comptage Spark SQL sur les tables existantes, sans recalcul des variables. La version locale de `compose run` refuse `--no-build`. Compose peut reconstruire les images lors du contrôle. Le comptage a terminé avec `Spark exit=0`. Garder les journaux séparés de la sortie standard sous Windows PowerShell.

```powershell
@'
import sys,glob
sys.path[:0]=['/opt/spark/python',*glob.glob('/opt/spark/python/lib/*.zip')]
from pyspark.sql import SparkSession
s=SparkSession.builder.master('local[2]').enableHiveSupport().getOrCreate()
s.sparkContext.setLogLevel('ERROR')
for db in ['cmapss_raw','cmapss_prepared','cmapss_features','cmapss_ml_classification','cmapss_ml_regression']:
    for t in s.catalog.listTables(db):
        print(db,t.name,s.table(db+'.'+t.name).count(),flush=True)
s.stop()
'@ | docker compose run --rm --no-deps -T -e HADOOP_USER_NAME=hive spark python3 - 2>&1 | Select-String 'cmapss_|Exception|Error:|failed'
```

| FD001 à FD004 | Entraînement | Test complet | RUL et test features |
|---|---:|---:|---:|
| FD001 | 20631 | 13096 | 100 |
| FD002 | 53759 | 33991 | 259 |
| FD003 | 24720 | 16596 | 100 |
| FD004 | 61249 | 41214 | 248 |

Les 12 tables brutes et les 12 préparées concordent en effectifs. Les 8 tables de variables conservent les cycles d'entraînement et une ligne par moteur de test.

| Source | Métriques | Prédictions | Benchmarks | Tuning |
|---|---:|---:|---:|---:|
| Hive classification | 16 | 2828 | 113 | 412 |
| PostgreSQL classification | 8 | 1414 | 113 | 412 |
| Hive et PostgreSQL régression | 64 | 1414 | 69 | 32 |

PostgreSQL expose le comparatif de référence de classification. Hive conserve les deux comparatifs. Les deux systèmes contiennent aussi 209794 lignes de trajectoires.

### Comparaison avant et après intervention

Exécuter le bloc avant et après pour comparer les sorties. Les neuf couples effectif et empreinte PostgreSQL, les inventaires HDFS et les identifiants de volumes sont restés identiques. Le dossier des modèles contient 98 fichiers pour 10757318 octets. Les tailles et effectifs HDFS ne constituent pas une comparaison octet par octet.

```powershell
$tables = 'classification_metrics','classification_predictions','classification_tuning','classification_benchmarks','regression_metrics','regression_predictions','regression_tuning','regression_benchmarks','trajectory_predictions'
foreach ($table in $tables) {
    docker compose exec -T postgres psql -XAt -v ON_ERROR_STOP=1 -U maintenance_admin -d predictive_maintenance -c "SELECT '$table',count(*),md5(string_agg(md5(t::text),'' ORDER BY md5(t::text))) FROM $table t;"
}
docker compose exec -T namenode hdfs dfs -count /data/models /data/features/cmapss /data/prepared/cmapss /data/raw/cmapss /data/benchmarks '/warehouse/tablespace/external/hive/cmapss_ml*.db'
docker compose --profile "*" ps -aq | ForEach-Object {docker inspect --format '{{range .Mounts}}{{if .Name}}{{println .Name}}{{end}}{{end}}' $_} | Sort-Object -Unique
```
