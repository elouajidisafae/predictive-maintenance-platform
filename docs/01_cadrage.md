# Étape 1 — Cadrage

Le projet vise la maintenance prédictive de moteurs à partir des données de capteurs NASA C-MAPSS. Le pipeline commence par FD001 et sera étendu aux autres sous-ensembles selon la feuille de route.

HDFS stocke les données, Hive fournit le catalogue et Spark exécute les traitements batch. PostgreSQL héberge le metastore et la base destinée à la restitution. Power BI est prévu pour les tableaux de bord. Les services sont conteneurisés pour rendre le déploiement reproductible entre les postes Windows.

Suite de la réalisation : [environnement Windows](02_environnement.md), [infrastructure](03_infrastructure.md), [exploration](04_exploration.md), [ingestion](05_ingestion.md), [préparation](06_preparation.md) et [benchmark des formats de stockage](07_benchmark_stockage.md).
