# Contrat commun des résultats Spark ML

La régression RUL et la classification `failure_risk` utilisent la même [préparation des données](10_feature_engineering.md). Chaque pipeline peut être exécuté et évalué séparément avec ses quatre modèles. Le contrat ci-dessous fixe les sorties pour l’échange entre les deux pipelines, puis pour l’intégration dans React et Power BI.

## Schémas Hive et PostgreSQL

| Donnée | Tables Hive en Parquet | Tables PostgreSQL |
|---|---|---|
| Métriques | `cmapss_ml_regression.model_metrics` et `cmapss_ml_classification.model_metrics` | `regression_metrics`, `classification_metrics` |
| Prédictions | `cmapss_ml_regression.model_predictions` et `cmapss_ml_classification.model_predictions` | `regression_predictions`, `classification_predictions` |
| Chronométrage | `cmapss_ml_regression.model_benchmarks` et `cmapss_ml_classification.model_benchmarks` | `regression_benchmarks`, `classification_benchmarks` |
| Optimisation | `cmapss_ml_regression.model_tuning` et `cmapss_ml_classification.model_tuning` | `regression_tuning`, `classification_tuning` |

La base PostgreSQL commune est `predictive_maintenance`. Les résultats de Hive sont la source à exporter par JDBC. Les temps figurent aussi dans les métriques pour faciliter leur lecture dans les dashboards. Les quatre tables supplémentaires permettent de conserver les mesures de performance et les essais d’hyperparamètres de l’organisation à huit tables.

## Règles de publication

| Champs | Convention |
|---|---|
| `experiment_id` | Identifie une exécution pour un jeu, un modèle et un protocole donné. Conserver le même identifiant dans toutes ses tables. Utiliser un identifiant différent si le découpage, l’horizon ou la fenêtre changent. |
| `dataset`, `model_name` | FD001 à FD004 et libellé stable du modèle. |
| `feature_engineering`, `optimization` | Booléen pour indiquer la présence de variables dérivées. Valeurs `before` et `after` pour l’optimisation. |
| `seed`, `experiment_date` | Graine de type BIGINT et date-heure d’exécution exprimée en UTC. |
| `train_time_sec`, `prediction_time_sec` | Durées en secondes dans les métriques et benchmarks. Le job doit matérialiser ses prédictions pour inclure leur calcul dans le chronométrage Spark. |
| `engine_id`, `cycle` | Identifie une prédiction dans une expérience. Pour la comparaison finale, utiliser le dernier cycle observé par moteur du test. |
| `trial_id`, `params_json`, `metric_name`, `metric_value`, `is_best` | Un essai d’hyperparamètres par ligne. Inclure le jeu et le protocole de validation dans la documentation de l’expérience. |

**Régression** utilise `rmse`, `mae`, `r2`, `rul_actual` et `rul_predicted`. **Classification** utilise `accuracy`, `precision`, `recall`, `f1_score` et `auc` (ROC AUC). Les colonnes `failure_risk_actual` et `failure_risk_predicted` servent à construire la matrice de confusion. `failure_probability` est la probabilité de la classe positive quand le modèle la fournit.

Comparer les modèles sur les mêmes moteurs, avec le même découpage, les mêmes métriques et le même horizon. Ajuster la sélection de variables et les hyperparamètres sur l’apprentissage et la validation. Réserver le test final à l’évaluation des modèles retenus. Le futur export JDBC devra gérer les relances par `experiment_id` et éviter le remplacement global des tables.

## Créer les tables sur Windows

Depuis PowerShell à la racine du dépôt :

```powershell
docker compose up -d --wait --wait-timeout 300 hive-server
if ($LASTEXITCODE -ne 0) { throw 'HiveServer2 ne répond pas.' }

Get-Content -Raw .\scripts\ml\create_hive_tables.sql |
    docker compose exec -T hive-server beeline -u jdbc:hive2://localhost:10000/default -n hive -f /dev/stdin
if ($LASTEXITCODE -ne 0) { throw 'La création des tables Hive a échoué.' }

Get-Content -Raw .\scripts\ml\create_postgres_tables.sql |
    docker compose exec -T postgres psql -U maintenance_admin -d postgres -f -
if ($LASTEXITCODE -ne 0) { throw 'La création des tables PostgreSQL a échoué.' }
```

Les scripts peuvent être relancés. Le script PostgreSQL crée la base si elle manque sur un volume existant. Il conserve les bases PostgreSQL déjà utilisées par le projet.

Pour contrôler les schémas :

```powershell
docker compose exec -T hive-server beeline -u jdbc:hive2://localhost:10000/default -n hive -e "SHOW TABLES IN cmapss_ml_regression; SHOW TABLES IN cmapss_ml_classification;"
docker compose exec -T postgres psql -U maintenance_admin -d predictive_maintenance -c "\dt"
```

Attendre quatre tables dans chaque base Hive et huit tables dans `predictive_maintenance`. Elles seront alimentées par les prochains scripts d’entraînement et d’export JDBC. Le comparateur React utilise actuellement un CSV. L’adaptation des sorties Hive ou PostgreSQL à son format relève de l’intégration de la visualisation ML.

## Vérifications réalisées lors de l’intégration

Spark a créé les deux bases de résultats et les huit tables Parquet dans un catalogue Hive de test. PostgreSQL a créé la base et ses huit tables dans un conteneur temporaire. Une seconde exécution du script PostgreSQL a confirmé que les mêmes tables restent en place.

Le test des features sur des données simulées a confirmé les valeurs de Range et Trend pour des fenêtres de 2 et 5 cycles, les 171 entrées ML et la relecture des tables Parquet à 175 colonnes. La validation des volumes et des valeurs sur les quatre jeux NASA dans le projet Docker reste à réaliser.
