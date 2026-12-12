# Étape 1 — Cadrage

Le projet exploite les capteurs NASA C-MAPSS pour estimer la durée de vie restante et détecter un risque de panne à 30 cycles. Le parcours validé sur FD001 a été étendu à FD002, FD003 et FD004.

HDFS stocke les données, Hive fournit le catalogue et Spark exécute les traitements batch. PostgreSQL héberge le metastore et la base destinée à la restitution. Power BI est prévu pour les tableaux de bord. Les services sont conteneurisés pour rendre le déploiement reproductible entre les postes Windows.

## Parcours de reproduction

Exécuter les blocs PowerShell depuis la racine. Sur un poste déjà alimenté, commencer par les contrôles de lecture et les [empreintes des archives](../data/README.md). Les commandes d’écriture sont destinées à une installation neuve. Après une erreur de commande externe, contrôler `$LASTEXITCODE` avant de continuer.

| Ordre | Entrée et opération | Sortie à contrôler |
|---|---|---|
| [02](02_environnement.md) puis [03](03_infrastructure.md) | Windows, Docker Desktop, configuration Compose | HDFS accessible, catalogue Hive joignable depuis Spark |
| [04](04_exploration.md) | Contrôler les trois TXT de chacun des quatre jeux | Volumes NASA et continuité des cycles |
| [05](05_ingestion.md) | Convertir, transférer dans HDFS puis déclarer les CSV | 12 tables externes dans `cmapss_raw` |
| [06](06_preparation.md) | Vérifier les clés et types puis écrire en Parquet | 12 tables dans `cmapss_prepared` |
| [07](07_benchmark_stockage.md) puis [09](09_benchmark_acces.md) | Comparer les formats puis les accès et les volumes | [132 observations historiques](resultats-benchmarks/README.md) |
| [10](10_feature_engineering.md) | Construire les cibles et les fenêtres par moteur | 8 tables `w5_h30` dans `cmapss_features` |

Les benchmarks servent à justifier les choix techniques. La construction des variables lit directement les tables de l’étape 06. Elle ne nécessite ni de rejouer les mesures ni de démarrer HBase. La [suite ML](11_contrat_resultats_ml.md) utilise les mêmes tables de variables pour les deux tâches.
