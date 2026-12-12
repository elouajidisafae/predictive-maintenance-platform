# Dossier de transfert — Partie Régression (Tâches 6, 7 et 8)

Ce dossier regroupe l'ensemble des résultats, exports CSV, logs d'exécution, hyperparamètres retenus, scripts et documentation de la partie **Machine Learning — Régression (`RUL`)** sur NASA C-MAPSS (`FD001` à `FD004`), afin de pouvoir les intégrer directement (rapport, comparaison avec la Classification, Power BI) sans relancer les entraînements.

## Contenu du dossier

| Chemin | Description |
| --- | --- |
| `csv/model_metrics.csv` | Export CSV de `cmapss_ml_regression.model_metrics` / `regression_metrics` (**64 lignes** : `with_fe` et `without_fe`, Approches A et B, `FD001`–`FD004`, 4 modèles, `Val_RMSE`, `Test_RMSE`, `MAE`, `MSE`, `R²`, `NASA_Score`, `is_best_val`). |
| `csv/model_predictions.csv` | Export CSV de `cmapss_ml_regression.model_predictions` / `regression_predictions` (**1 414 lignes** : prédictions détaillées par moteur sur `test` des 5 meilleurs modèles — `707` Approche A + `707` Approche B). |
| `csv/model_benchmarks.csv` | Export CSV de `cmapss_ml_regression.model_benchmarks` / `regression_benchmarks` (**64 lignes** : `train_sec`, `val_pred_sec`, `test_pred_sec`, `total_pred_sec`). |
| `csv/model_tuning.csv` | Export CSV de `cmapss_ml_regression.model_tuning` / `regression_tuning` (**32 lignes** : comparatif avant/après optimisation, `is_selected`, `selected_params`, temps de tuning). |
| `winning_models_summary.json` | Synthèse JSON des 5 configurations gagnantes sélectionnées strictement sur `Val_RMSE`. |
| `logs/` | Logs bruts d'exécution (`*_baseline.log`, `*_tuning.log`, `*_eval.log`). |
| `scripts/` | Scripts PySpark utilisés (`train_regression.py`, `tune_regression.py`, `evaluate_regression.py`, `save_regression_hive.py`, `export_regression_postgres.py`). |
| `docs/12_ml_regression.md` | Documentation complète et commandes PowerShell utilisées (entraînement, tuning, évaluation, stockage Hive, export PostgreSQL). |

## Conventions et correspondance des bases

* **Run ID :** `lot1_v1`
* **Split anti-fuite :** `80 % / 20 %` par moteur (`seed = 42`) — clé `("engine_id",)` en Approche A, `("dataset", "engine_id")` en Approche B.
* **Base Hive (Parquet, `/data/ml/regression/`) :** `cmapss_ml_regression` (`model_metrics`, `model_predictions`, `model_benchmarks`, `model_tuning`).
* **Base PostgreSQL (JDBC) :** `predictive_maintenance` (`regression_metrics`, `regression_predictions`, `regression_benchmarks`, `regression_tuning`).
* **Jeux de variables comparés :** `with_fe` (`171` features) vs `without_fe` (`24` features brutes).

## Meilleurs modèles sélectionnés sur `Val_RMSE`

| Approche | Jeu d'entraînement | Meilleur modèle | Hyperparamètres | `Val_RMSE` (base → opti) |
| --- | --- | --- | --- | --- |
| A | `FD001` | `RandomForestRegressor` | `maxDepth=10, numTrees=30` | `45.00 → 44.37` |
| A | `FD002` | `RandomForestRegressor` | `maxDepth=10, numTrees=50` | `49.81 → 47.25` |
| A | `FD003` | `LinearRegression` | `elasticNetParam=0.5, regParam=1.0` | `70.77 → 69.25` |
| A | `FD004` | `RandomForestRegressor` | `maxDepth=10, numTrees=50` | `60.58 → 56.10` |
| B | `GLOBAL` | `RandomForestRegressor` | `maxDepth=10, numTrees=30` | `59.91 → 55.52` |
