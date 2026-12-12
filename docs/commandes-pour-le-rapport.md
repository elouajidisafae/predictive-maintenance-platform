# Commandes et résultats pour le rapport

Ce guide reprend les commandes de vérification et d’exécution utilisées sur Windows, jusqu’à la fin de l’étape 5. Les commandes se lancent depuis **PowerShell**, à la racine du dépôt, avec Docker Desktop ouvert pour les opérations Docker. Les sous-commandes `docker compose exec` s’exécutent à l’intérieur des conteneurs. Exécuter les blocs dans l’ordre et vérifier le résultat de chacun avant de poursuivre.

## 1. Récupérer la version de travail

Depuis le dossier du dépôt déjà cloné :

```powershell
git switch feature/setup-environnement
git pull --ff-only origin feature/setup-environnement
git log -1 --oneline
```

La validation des tables FD001 sur Windows a été réalisée à partir du commit `0702648`. Le numéro affiché peut être plus récent lorsque la branche avance.

## 2. Vérifier l’environnement Windows

```powershell
git --version
docker version
docker compose version
docker run --rm hello-world
docker info --format 'CPU logiques: {{.NCPU}} | RAM en octets: {{.MemTotal}}'
```

**Résultats observés.** Git 2.49.0, Docker 28.5.1 et Compose 2.40.2. Le contexte Docker `desktop-linux` et le message `Hello from Docker!` ont confirmé que les conteneurs Linux démarrent depuis PowerShell. Le moteur Docker disposait de 4 cœurs logiques et d’environ 13,7 Gio de RAM lors du contrôle.

## 3. Démarrer et vérifier l’infrastructure

### PostgreSQL 16

Créer le fichier local `.env` s’il manque. Il contient le mot de passe et reste ignoré par Git.

```powershell
if (-not (Test-Path -LiteralPath .env)) {
    "POSTGRES_PASSWORD=$([guid]::NewGuid().ToString('N'))" |
        Set-Content -LiteralPath .env -Encoding ascii
}
git check-ignore .env
docker compose config --quiet
docker compose up -d --build --wait postgres
docker compose ps postgres
docker compose exec -T postgres psql -U maintenance_admin -d postgres -c "SELECT datname FROM pg_database WHERE datname IN ('hive_metastore', 'maintenance_reporting') ORDER BY datname;"
```

**Résultat observé.** PostgreSQL était `healthy` et la requête a renvoyé les deux bases initiales. `hive_metastore` sert au catalogue Hive. La restitution ML utilise `predictive_maintenance`, créée ultérieurement par le [script SQL ML](../scripts/ml/sql/create_postgres_tables.sql). La requête ci-dessus filtre uniquement les deux bases initiales.

### Hadoop HDFS 3.4.2

```powershell
docker compose up -d --build --wait --wait-timeout 180 namenode datanode
docker compose ps namenode datanode
docker compose exec -T namenode timeout 75 hdfs dfsadmin -safemode wait
docker compose exec -T namenode hdfs dfsadmin -report -live
docker compose exec -T namenode bash -ec 'echo maintenance-hdfs-ok | hdfs dfs -put -f - /maintenance-smoke.txt'
docker compose exec -T namenode hdfs dfs -cat /maintenance-smoke.txt
```

**Résultat observé.** Les deux conteneurs étaient `healthy`, le rapport indiquait `Live datanodes (1)` et la lecture a renvoyé `maintenance-hdfs-ok`.

### Hive 4.0.1

```powershell
docker compose up -d --build --wait --wait-timeout 300 hive-server
docker compose ps hive-metastore hive-server
docker compose exec -T hive-server beeline -u jdbc:hive2://localhost:10000/default -n hive -e 'SHOW DATABASES'
```

**Résultat observé.** Le metastore et HiveServer2 étaient `healthy`. Beeline s’est connecté et a affiché la base `default`. Le test suivant crée la table de démonstration utilisée par Spark.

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

**Résultat observé.** Beeline et HDFS ont tous deux renvoyé `maintenance-hive-ok`.

### Spark 4.0.1 en mode local

```powershell
docker compose run --build --rm spark
docker compose run --rm spark /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1g /opt/project/scripts/03_infrastructure/check_hive.py
```

**Résultats observés sur Windows.** `Spark read from HDFS: maintenance-hive-ok` puis `Spark SQL read from Hive: maintenance-hive-ok`. La première commande lit le fichier par son URI HDFS. La seconde retrouve la table dans le metastore et lit son contenu.

## 4. Explorer les fichiers NASA FD001

Créer le dossier local destiné aux données brutes.

```powershell
New-Item -ItemType Directory -Path .\data\raw -Force | Out-Null
```

Extraire `train_FD001.txt`, `test_FD001.txt` et `RUL_FD001.txt` dans ce dossier, puis vérifier les fichiers.

```powershell
Get-ChildItem .\data\raw -File -Filter '*FD001.txt'
python .\scripts\04_exploration\validate_fd001.py --raw-dir .\data\raw
```

**Résultat observé.** `FD001 validation passed.` Les fichiers de trajectoires contenaient 26 colonnes, 100 moteurs chacun et des cycles continus. Le fichier RUL contenait 100 valeurs valides. Les scénarios testés avec des données simulées sont décrits dans [l’exploration FD001](04_exploration.md).

## 5. Convertir, charger et interroger FD001

### Convertir les TXT en CSV et charger HDFS

```powershell
python .\scripts\05_ingestion\convert_fd001.py --raw-dir .\data\raw --output-dir .\data\staging
.\scripts\05_ingestion\upload_fd001.ps1
docker compose exec -T namenode hdfs dfs -ls -R /data/raw/cmapss/fd001
```

**Résultats observés.** La conversion a réussi sur les fichiers NASA. Le chargement a confirmé les trois empreintes SHA-256 et affiché `FD001 HDFS upload completed.` Chaque table lit son propre sous-dossier HDFS. Le script retire l’en-tête de la copie chargée, car Spark l’avait compté comme une ligne malgré le paramètre Hive de saut d’en-tête lors du premier test de validation.

### Créer les tables Hive et contrôler leurs volumes avec Spark SQL

```powershell
docker compose up -d --wait --wait-timeout 300 hive-server
Get-Content -Raw .\scripts\05_ingestion\create_fd001_tables.sql |
    docker compose exec -T hive-server beeline -u jdbc:hive2://localhost:10000/default -n hive -f /dev/stdin

docker compose run --build --rm spark /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1g /opt/project/scripts/05_ingestion/check_fd001_tables.py
```

**Résultat observé sur Windows avec les données NASA.**

```text
cmapss_raw.fd001_train: 20631 rows, 100 engines
cmapss_raw.fd001_test: 13096 rows, 100 engines
cmapss_raw.fd001_rul: 100 rows, 100 engines
FD001 Hive tables validation passed.
```

Pour illustrer le tutoriel, les sorties `docker compose ps`, `Live datanodes (1)`, les trois vérifications SHA-256 et le bilan Spark final montrent les résultats des étapes d’installation et d’ingestion.

## 6. Préparer et vérifier les données avec Spark

Spark vérifie notamment les valeurs numériques, les doublons, la continuité des cycles et la correspondance entre les moteurs de test et les valeurs RUL. Le job écrit puis relit les tables Parquet `train`, `test` et `rul`. Le message `prepared tables validation passed.` confirme que leurs lignes correspondent aux tables brutes.

Pour reproduire les contrôles sur FD002, FD003 et FD004, suivre successivement l’[exploration](04_exploration.md), l’[ingestion](05_ingestion.md) et la [préparation](06_preparation.md). Ce dernier document donne les nombres de lignes pour les quatre sous-ensembles.

## 7. Comparer Avro, ORC et Parquet

Suivre le [protocole de stockage](07_benchmark_stockage.md) pour chaque table d’entraînement. Relever les neuf essais, la taille et les temps, puis conserver le CSV. Les mesures exploitables et les consignes d’export sont dans le [dossier des résultats](resultats-benchmarks/stockage/README.md).

## 8. Vérifier HBase et ZooKeeper

Suivre le [tutoriel d’infrastructure](03_infrastructure.md#hbase-et-zookeeper). Relever l’état des deux services et vérifier que la table temporaire renvoie `maintenance-hbase-ok`. Sur Windows, ZooKeeper et HBase ont atteint l’état `healthy`. Le test a créé une table temporaire, écrit la valeur `maintenance-hbase-ok`, relu cette valeur et supprimé la table. Les deux incidents de démarrage et leurs corrections sont documentés dans le tutoriel d’infrastructure.

## 9. Comparer les accès et mesurer la scalabilité

Suivre le [tutoriel Parquet–HBase](09_benchmark_acces.md). Exécuter d’abord le test sur 20 631 lignes, vérifier les six mesures et l’égalité des données relues. Lancer ensuite les trois volumes à ressources constantes et vérifier les 18 mesures. Archiver les deux CSV dans les dossiers [accès](resultats-benchmarks/acces/README.md) et [scalabilité](resultats-benchmarks/scalabilite/README.md).

## Bilan des parties 1 à 3

| Partie | Validation |
|---|---|
| 1. Infrastructure | Docker Compose, PostgreSQL, HDFS, Hive et Spark vérifiés sur Windows. ZooKeeper et HBase opérationnels. Lecture de la valeur de test HBase confirmée. |
| 2. Ingestion et préparation | FD001 à FD004 validés, convertis et copiés dans HDFS. Les tables Hive brutes et les tables Parquet préparées couvrent `train`, `test` et `rul` pour chaque jeu. |
| 3. Benchmarks Big Data | 12 CSV et 132 mesures archivés pour FD001 à FD004. Le dossier contient 36 mesures de stockage, 24 mesures d’accès et 72 mesures de scalabilité. |

Les [résultats](resultats-benchmarks/README.md) donnent les médianes et la provenance des mesures. Parquet occupe le moins d’espace sur les quatre sous-ensembles dans le benchmark de stockage. HBase obtient les latences médianes les plus courtes pour la lecture d’un cycle et de l’historique d’un moteur dans les essais d’accès ciblé.

## 10. Construire les variables et les cibles des modèles

Suivre le [tutoriel du feature engineering](10_feature_engineering.md) dans l’ordre. Sur un jeu, le contrôle attend 147 variables temporelles ajoutées, 175 colonnes dans les tables de sortie et 171 variables d’entrée des modèles. Capturer le test numérique de Range et Trend, le bilan des cibles et la relecture des tables Hive.

## Préparer les sorties de régression et de classification

Le [contrat commun Spark ML](11_contrat_resultats_ml.md) donne les conventions et les commandes pour préparer les tables Hive et PostgreSQL.
