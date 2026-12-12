# Étape 12 — Machine Learning : Régression (`RUL`)

Ce document décrit l'entraînement et l'évaluation des quatre modèles de régression Spark ML pour prédire la durée de vie restante (`rul`) à partir des tables de features Hive (`cmapss_features`).

## 12.1 — Entraînement des 4 modèles de régression (Approches A et B)

Le script [train_regression.py](../scripts/12_ml_regression/train_regression.py) implémente les quatre algorithmes suivants avec `seed = 42` :

* `LinearRegression` (avec `StandardScaler(withMean=True, withStd=True)` ajusté **uniquement sur `train_split`**)
* `DecisionTreeRegressor`
* `RandomForestRegressor`
* `GBTRegressor`

### Préparation et prévention des fuites de données

1. **Lecture des tables Hive :** `cmapss_features.fd00{1..4}_train_features` et `fd00{1..4}_test_features` (`175` colonnes, `0` valeur nulle/`NaN`/`Inf`).
2. **Sélection des colonnes :** `rul` en cible (`double`) et les `171` variables explicatives (exclusion stricte de `engine_id`, `cycle`, `dataset`, `rul`, `failure_risk`).
3. **Séparation 80 % / 20 % par moteur (`seed = 42`) :**
   * **Approche A (séparée — 16 entraînements) :** découpage par `engine_id` sur chaque dataset (`FD001` à `FD004`), puis évaluation sur `val_split` et le jeu `test` correspondant.
   * **Approche B (globale — 4 entraînements) :** union des 4 jeux d'entraînement avec la clé composite `(dataset, engine_id)` pour éviter toute collision d'identifiants entre sous-ensembles, entraînement global, puis évaluation sur `val_split` et sur chacun des 4 jeux de test séparément.
4. **Rôle des jeux de données :** les métriques sur `val` (`Val_RMSE`, `Val_MAE`, `Val_R2`) servent à comparer et sélectionner les modèles ; les jeux `test` restent réservés à l'évaluation finale.

### Exécution sur Windows (PowerShell)

1. **Vérifier la préparation ML et les splits sans lancer d'entraînement :**
   ```powershell
   docker compose up -d --wait --wait-timeout 300 hive-metastore
   docker compose run --rm spark /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1g /opt/project/scripts/12_ml_regression/train_regression.py --check-only
   ```

2. **Tester rapidement l'Approche A sur `FD001` uniquement (4 entraînements) :**
   ```powershell
   docker compose run --rm spark /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 2g /opt/project/scripts/12_ml_regression/train_regression.py --approach A --dataset FD001
   ```

3. **Lancer l'ensemble complet (Approche A : 16 entraînements + Approche B : 4 entraînements) :**
   ```powershell
   docker compose run --rm spark /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 2g /opt/project/scripts/12_ml_regression/train_regression.py --approach ALL
   ```

### Résultat attendu

* `0` moteur partagé entre `train_split` et `val_split` (Approches A et B).
* Tableau récapitulatif des `32` évaluations (`16` en Approche A + `16` en Approche B : `4` modèles × `4` jeux de test), avec `RMSE`, `MAE`, `R²` sur `val` et `test` et temps d'entraînement.
* Message final : `Regression training validation passed.` (code de sortie `0`).

## 12.2 — Optimisation des hyperparamètres

Le script [tune_regression.py](../scripts/12_ml_regression/tune_regression.py) optimise les quatre modèles sur le split 80 % / 20 % **par moteur** (`seed = 42`) afin d'éviter toute fuite de données entre cycles d'un même moteur :

* **`LinearRegression` (6 combinaisons) :** `regParam` $\in \{0.01, 0.1, 1.0\}$, `elasticNetParam` $\in \{0.0, 0.5\}$ (`StandardScaler` ajusté uniquement sur `train_split`).
* **`DecisionTreeRegressor` (6 combinaisons) :** `maxDepth` $\in \{4, 6, 8\}$, `minInstancesPerNode` $\in \{5, 10\}$.
* **`RandomForestRegressor` (4 combinaisons) :** `numTrees` $\in \{30, 50\}$, `maxDepth` $\in \{6, 10\}$.
* **`GBTRegressor` (4 combinaisons) :** `(maxIter, maxDepth, stepSize)` $\in \{(30, 3, 0.1), (30, 5, 0.05), (50, 3, 0.05), (50, 4, 0.1)\}$.

Les meilleurs hyperparamètres sont sélectionnés **strictement sur `Val_RMSE`**, puis comparés à la baseline sur `val` et `test` (`BaseVal` vs `TuneVal`, `BaseTst` vs `TuneTst`, `dTst`, `Tune(s)`, `Pred(s)`).

### Exécution sur Windows (PowerShell)

1. **Test rapide en Approche A sur `FD001` :**
   ```powershell
   docker compose exec -T spark /opt/spark/bin/spark-submit --master "local[2]" --driver-memory 2g /opt/project/scripts/12_ml_regression/tune_regression.py --approach A --dataset FD001 | Tee-Object -FilePath .\fd001_tuning.log
   ```

2. **Approche A complète (`FD001`–`FD004`, 80 entraînements) :**
   ```powershell
   docker compose exec -T spark /opt/spark/bin/spark-submit --master "local[2]" --driver-memory 2g /opt/project/scripts/12_ml_regression/tune_regression.py --approach A | Tee-Object -FilePath .\approach_A_tuning.log
   ```

3. **Approche B globale (20 entraînements) :**
   ```powershell
   docker compose exec -T spark /opt/spark/bin/spark-submit --master "local[2]" --driver-memory 2g /opt/project/scripts/12_ml_regression/tune_regression.py --approach B | Tee-Object -FilePath .\approach_B_tuning.log
   ```

## 12.3 — Évaluation complète et comparaisons (Sous-tâches 3 à 6)

Le script [evaluate_regression.py](../scripts/12_ml_regression/evaluate_regression.py) regroupe l'évaluation complète sans fuite de données :

* **Sous-tâche 3 (Métriques complètes) :** `RMSE`, `MAE`, `MSE`, `R²` et `NASA Score` asymétrique (`NASA_Tot` et `NASA_Avg`), avec sélection des hyperparamètres strictement sur `Val_RMSE` (`--tuning-mode tune`, ou `--tuning-mode baseline` pour un test rapide).
* **Sous-tâche 4 (Avec vs Sans Feature Engineering) :** compare `with_fe` (`171` features) et `without_fe` (`24` features brutes : `3` réglages + `21` capteurs) sur **exactement les mêmes splits 80/20 par moteur (`seed = 42`)**.
* **Sous-tâche 5 (`FD001` vs `FD002` vs `FD003` vs `FD004`) :** compare le meilleur modèle retenu sur validation pour chaque sous-ensemble et approche (`A` vs `B`).
* **Sous-tâche 6 (Temps d'exécution) :** mesure séparément `Train(s)`, `ValPred(s)` et `TstPred(s)`.

### Exécution sur Windows (PowerShell)

1. **Vérification sans entraînement (`--check-only`) :**
   ```powershell
   docker compose exec -T spark /opt/spark/bin/spark-submit --master "local[2]" --driver-memory 2g /opt/project/scripts/12_ml_regression/evaluate_regression.py --check-only
   ```

2. **Test complet sur `FD001` (Approche A, Avec vs Sans FE, mode `tune`) :**
   ```powershell
   docker compose exec -T spark /opt/spark/bin/spark-submit --master "local[2]" --driver-memory 2g /opt/project/scripts/12_ml_regression/evaluate_regression.py --approach A --dataset FD001 --feature-set both --tuning-mode tune | Tee-Object -FilePath .\fd001_eval.log
   ```

3. **Approche A complète (`FD001`–`FD004`) puis Approche B globale :**
   ```powershell
   docker compose exec -T spark /opt/spark/bin/spark-submit --master "local[2]" --driver-memory 2g /opt/project/scripts/12_ml_regression/evaluate_regression.py --approach A --feature-set both --tuning-mode tune | Tee-Object -FilePath .\approach_A_eval.log
   docker compose exec -T spark /opt/spark/bin/spark-submit --master "local[2]" --driver-memory 2g /opt/project/scripts/12_ml_regression/evaluate_regression.py --approach B --feature-set both --tuning-mode tune | Tee-Object -FilePath .\approach_B_eval.log
   ```

## 12.4 — Stockage des résultats dans Hive (`cmapss_ml_regression`)

Le script [save_regression_hive.py](../scripts/12_ml_regression/save_regression_hive.py) évite de relancer le tuning ou l'évaluation comparative :
* Il lit directement les métriques (`64` lignes), benchmarks (`64` lignes) et résultats du tuning (`32` lignes + `5` modèles gagnants) depuis les fichiers `.log` du Lot 1 (`approach_A_eval.log`, `approach_B_eval.log`, `approach_A_tuning.log`, `approach_B_tuning.log`).
* Il réentraîne **uniquement les 5 meilleurs modèles sélectionnés** avec leurs hyperparamètres optimaux pour générer les `1 414` prédictions détaillées sur `test` (`707` moteurs en Approche A + `707` en Approche B).
* Il enregistre les 4 tables au format **Parquet** dans `cmapss_ml_regression` (`/data/ml/regression/`) avec la stratégie idempotente `--if-exists replace-run` (identifiée par `--run-id`, par défaut `lot1_v1`, afin d'éviter les doublons sans écraser d'autres runs).

| Table Hive | Contenu | Lignes attendues (`lot1_v1`) |
| --- | --- | ---: |
| `cmapss_ml_regression.model_metrics` | Métriques complètes (`RMSE`, `MAE`, `MSE`, `R²`, `NASA_Score`) | 64 |
| `cmapss_ml_regression.model_predictions` | Prédictions détaillées par moteur sur `test` | 1 414 |
| `cmapss_ml_regression.model_benchmarks` | Temps d'entraînement et de prédiction | 64 |
| `cmapss_ml_regression.model_tuning` | Comparatif avant/après tuning et hyperparamètres sélectionnés | 32 |

## 12.5 — Export vers PostgreSQL (`predictive_maintenance` via JDBC)

Le script [export_regression_postgres.py](../scripts/12_ml_regression/export_regression_postgres.py) lit les 4 tables depuis Hive `cmapss_ml_regression` et les exporte via Spark JDBC (`/opt/spark/hive-client/postgresql-42.7.8.jar`) vers la base PostgreSQL `predictive_maintenance` :

* `model_metrics` $\rightarrow$ `regression_metrics`
* `model_predictions` $\rightarrow$ `regression_predictions`
* `model_benchmarks` $\rightarrow$ `regression_benchmarks`
* `model_tuning` $\rightarrow$ `regression_tuning`

La stratégie par défaut (`--if-exists replace-run`) supprime uniquement les lignes du `run_id` concerné avant insertion, puis vérifie le nombre de lignes par relecture JDBC.

### Exécution complète sur Windows (PowerShell)

```powershell
# 1. Préparer HDFS et PostgreSQL (sans supprimer de volumes existants)
docker compose exec -T namenode timeout 75 hdfs dfsadmin -safemode wait
docker compose exec -T namenode hdfs dfs -mkdir -p /data/ml/regression
docker compose exec -T namenode hdfs dfs -chown spark /data/ml/regression
docker compose exec -T postgres psql -U maintenance_admin -d postgres -c "CREATE DATABASE predictive_maintenance;"

# 2. Mettre à jour le conteneur spark (montage des logs + POSTGRES_PASSWORD)
docker compose up -d --wait spark

# 3. Vérifier et exécuter la sous-tâche 7 (Hive Parquet)
docker compose exec -T spark /opt/spark/bin/spark-submit --master "local[2]" --driver-memory 2g /opt/project/scripts/12_ml_regression/save_regression_hive.py --check-only
docker compose exec -T spark /opt/spark/bin/spark-submit --master "local[2]" --driver-memory 2g /opt/project/scripts/12_ml_regression/save_regression_hive.py --run-id lot1_v1 --if-exists replace-run

# 4. Vérifier et exécuter la sous-tâche 8 (Export PostgreSQL JDBC)
docker compose exec -T spark /opt/spark/bin/spark-submit --master "local[2]" --driver-memory 2g --jars /opt/spark/hive-client/postgresql-42.7.8.jar /opt/project/scripts/12_ml_regression/export_regression_postgres.py --check-only
docker compose exec -T spark /opt/spark/bin/spark-submit --master "local[2]" --driver-memory 2g --jars /opt/spark/hive-client/postgresql-42.7.8.jar /opt/project/scripts/12_ml_regression/export_regression_postgres.py --run-id lot1_v1 --if-exists replace-run
```
