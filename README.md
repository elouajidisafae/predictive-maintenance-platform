# Maintenance prédictive de moteurs avec NASA C-MAPSS

À partir des trajectoires de capteurs de FD001 à FD004, le projet estime la durée de vie restante (RUL, en cycles) et détecte les moteurs à risque de panne dans les 30 prochains cycles. Les deux tâches sont évaluées au dernier cycle observé de chaque moteur du test NASA.

[Reproduire sur un autre PC](docs/reproduction.md) · [Démonstration en 9 min 30](docs/demonstration.md) · [Préparer le rapport](docs/commandes-pour-le-rapport.md)

## Résultats de référence

- **Classification** — sur 707 moteurs dont 159 à risque, le GBT global historique détecte 142 risques et produit 27 fausses alertes. Les spécialistes en détectent 140 avec 30 fausses alertes. Le GBT réentraîné pour sauvegarde en détecte 141. [Comparaison et écarts](docs/synthese-classification.md)
- **Régression** — avec 171 entrées, les spécialistes obtiennent les plus faibles RMSE sur FD001 et FD002. Le modèle global est meilleur sur FD003 et FD004. Sur FD003, les deux R² sont négatifs. [Résultats et limites](docs/12_integration_regression.md)
- **Stockage** — 132 mesures archivées. Parquet occupe le moins d’espace sur les quatre jeux. HBase donne les accès les plus rapides à un cycle et à l’historique d’un moteur. [Protocole et médianes](docs/resultats-benchmarks/README.md)

## Architecture

```mermaid
flowchart TD
    A["NASA · 12 TXT"] --> B["Validation Python et conversion CSV"]
    B --> C["HDFS · tables externes Hive cmapss_raw"]
    C --> D["Spark SQL · Parquet cmapss_prepared"]
    D --> E["Fenêtre de 5 cycles · cmapss_features"]
    D --> F["Benchmarks de formats et accès HBase"]
    F --> G["CSV de mesures · FastAPI, React et Power BI"]
    E --> H["Spark ML · classification et régression"]
    H --> I["CSV historiques"]
    H --> J["HDFS · 10 modèles, manifestes et vérifications"]
    I --> K["Hive · métriques, prédictions, temps et optimisation"]
    J -->|Chronométrages séparés| K
    K -->|JDBC| L["PostgreSQL · predictive_maintenance"]
    L --> M["FastAPI · React · flotte et historique ML"]
    D -->|Exports de trajectoires| N["HBase · historiques capteurs"]
    N -->|REST local| M
    J --> O["Spark ML · lot de test à la demande"]
    E --> O
    O -->|Résultats temporaires| M
```

Docker Compose héberge les services Linux. Spark 4.0.1 fonctionne en mode local avec deux threads sur le poste de référence. PostgreSQL héberge aussi le catalogue Hive dans une base distincte. La [visualisation](docs/visualisation.md) distingue les comparatifs historiques de flotte et l’inférence temporelle des modèles sauvegardés.

## Démarrage sous Windows

Installer Git, Python et Docker Desktop avec WSL 2 et les conteneurs Linux. Ouvrir PowerShell à la racine d’une copie complète. Le [guide de reproduction](docs/reproduction.md) distingue installation neuve et poste déjà alimenté.

```powershell
git status -sb
docker version
docker compose version
Test-Path .\data\SHA256SUMS
```

Sur un poste neuf, suivre le guide pour créer le secret local et construire les images avant tout chargement. Sur un poste préparé, vérifier les services sans modifier les volumes.

```powershell
docker compose --profile "*" config --quiet
docker compose ps
```

## Organisation du dépôt

```text
compose.yaml                  Services, profils et volumes
docker/                       Images et configuration HDFS, Hive, Spark, HBase et PostgreSQL
scripts/
  03_infrastructure/          Vérification Spark et Hive
  04_exploration/             Validation des fichiers NASA
  05_ingestion/               Conversion CSV, transfert HDFS et tables brutes
  06_preparation/             Qualité et préparation Parquet
  07_benchmark_stockage/      Avro, ORC et Parquet
  09_benchmark_acces/         Accès HBase et Parquet, variation du volume
  10_feature_engineering/     Cibles et variables temporelles
  11_classification/          Modèles, contrôles, publications et export
  12_ml_regression/           Sources originales et scripts d’intégration
  ml/sql/                     Création des tables Hive et PostgreSQL
  ml/migrations/              Mise à niveau des anciens schémas
  visualisation/              Préparation des données de visualisation
data/
  classification/             Validation et comparatifs NASA par phase
  regression/lot1_v1/         CSV, neuf journaux et configurations
  SHA256SUMS                  Empreintes des 69 fichiers protégés
docs/resultats-benchmarks/    Archives utilisées par les applications
docs/                         Guides par étape et décisions techniques
apps/api/ et apps/web/        FastAPI et React
powerbi/                      Power Query, thème et documentation
```

Les TXT locaux, le secret `.env`, les volumes Docker et le rapport `.pbix` se transfèrent séparément. Les [contrôles d’intégrité](data/README.md) couvrent les archives et les sources originales indiquées dans le manifeste.

## Ordre d’exécution

1. [Cadrage](docs/01_cadrage.md), [environnement](docs/02_environnement.md) et [infrastructure](docs/03_infrastructure.md).
2. [Exploration](docs/04_exploration.md), [ingestion](docs/05_ingestion.md) et [préparation](docs/06_preparation.md).
3. Consulter les [formats de stockage](docs/07_benchmark_stockage.md) puis les [accès et la scalabilité](docs/09_benchmark_acces.md). Les mesures existantes suffisent pour le rapport.
4. [Feature Engineering](docs/10_feature_engineering.md) puis [contrat des tables ML](docs/11_contrat_resultats_ml.md).
5. [Classification](docs/11_classification.md) et [intégration de la régression](docs/12_integration_regression.md). Consulter aussi le [protocole original de régression](docs/12_ml_regression.md).
6. Vérifier les exports PostgreSQL avec le [contrôle commun](docs/11_contrat_resultats_ml.md). Les deux approches couvrent chacune les mêmes 707 moteurs.
