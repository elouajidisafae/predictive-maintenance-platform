# Architecture du projet

Le projet utilise Windows 11 et PowerShell pour le développement, avec Docker Compose et des conteneurs Linux. Power BI Desktop s'exécute sous Windows.

## Pipeline batch

Les fichiers NASA C-MAPSS (FD001 en premier) sont convertis en CSV et chargés dans HDFS. Hive organise les tables. PySpark et Spark SQL préparent les données, puis Spark ML produit les prédictions de risque de panne et de durée de vie restante. Les résultats sont stockés dans Hive et exportés via JDBC vers PostgreSQL pour Power BI. Les benchmarks comparent Avro, ORC et Parquet pour le stockage, puis Parquet et HBase pour les accès ciblés. ZooKeeper intervient avec HBase.

## Organisation du dépôt

| Chemin | Rôle |
| --- | --- |
| `compose.yaml` | Configuration des services Docker Compose |
| `docker/` | Images et configuration des services |
| `data/raw/`, `data/staging/` | Fichiers locaux de travail, ignorés par Git |
| `src/ingestion/`, `src/processing/` | Ingestion et traitements Spark SQL |
| `src/benchmarks/`, `src/features/` | Benchmarks et variables temporelles |
| `src/ml/`, `src/reporting/` | Modèles Spark ML et export JDBC |
| `sql/hive/`, `sql/reporting/` | Tables Hive et requêtes de reporting |
| `powerbi/`, `tests/`, `docs/` | Rapports, tests et documentation |

Les répertoires des étapes suivantes seront ajoutés au fil des livrables.

## PostgreSQL

Un conteneur PostgreSQL 16 héberge `hive_metastore` et `maintenance_reporting`. Le script SQL crée les bases lors de la première initialisation du volume. Les prochains services du réseau Compose pourront joindre PostgreSQL via `postgres:5432`.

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
