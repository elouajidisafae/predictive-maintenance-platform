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
