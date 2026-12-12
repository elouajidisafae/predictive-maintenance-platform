# Contrat commun des résultats Spark ML

La régression RUL et la classification `failure_risk` utilisent la même [préparation des données](10_feature_engineering.md). Chaque pipeline peut être exécuté et évalué séparément avec ses quatre modèles. Le contrat ci-dessous fixe les sorties pour l’échange entre les deux pipelines, puis pour l’intégration dans React et Power BI.

## État de référence et contrôle commun du 12 décembre 2026

| Tâche et destination | Métriques | Prédictions | Benchmarks | Optimisation |
|---|---:|---:|---:|---:|
| Classification Hive | 16 | 2 828 | 108 + 5 | 412 |
| Classification PostgreSQL | 8 | 1 414 | 108 + 5 | 412 |
| Régression Hive | 64 | 1 414 | 64 + 5 | 32 |
| Régression PostgreSQL | 64 | 1 414 | 64 + 5 | 32 |

Les volumes Hive correspondent aux publications documentées dans les guides de [classification](11_classification.md) et de [régression](12_integration_regression.md). Les cinq chronométrages supplémentaires de chaque tâche concernent les sauvegardes. Les durées absentes des archives restent NULL.

### Ordre de restauration des résultats

1. Vérifier les [empreintes locales](../data/README.md), démarrer HDFS, le metastore, HiveServer2 et PostgreSQL, puis créer les tables sur une installation neuve avec les commandes de la section « Créer les tables sur Windows ».
2. Charger les deux comparatifs de classification et la validation depuis les CSV. Publier les quatre CSV de régression avec le script d’intégration. Contrôler les lots dans Hive. Sans les sauvegardes, les nombres de chronométrages sont respectivement 108 et 64.
3. Exporter le comparatif GBT et le lot `lot1_v1` par JDBC en suivant les commandes de ce guide et de l’étape 5 du guide de régression. La classification exporte uniquement le comparatif final de référence. La régression conserve les métriques des deux variantes et les prédictions de la variante enrichie.
4. Pour vérifier les artefacts existants sans entraîner de modèle ni publier de chronométrage, consulter les rapports HDFS ci-dessous. Sur un ordinateur sans volumes HDFS, les CSV permettent de restaurer les résultats mais ne contiennent pas les modèles ajustés.

```powershell
$racines = @(
    '/data/models/classification/w5_h30/final-20261212',
    '/data/models/regression/w5_h30/regression-save-20261212'
)
foreach ($racine in $racines) {
    docker compose exec -T namenode hdfs dfs -ls $racine
    docker compose exec -T namenode hdfs dfs -cat "$racine/global/verification.json"
}
```

Chaque racine contient `fd001` à `fd004` et `global`. La lecture d’un rapport donne le résultat du contrôle enregistré. Elle ne recharge pas le modèle. En classification, `save_final_models.py --verify-only` peut encore publier des chronométrages Hive manquants. En régression, le pipeline sauvegardé inclut le prétraitement et conserve la partition d’apprentissage historique. En classification, l’ajustement final utilise toutes les trajectoires d’entraînement et le seuil est appliqué séparément.

### Visualisation, étape 2 — réglages et durées dans PostgreSQL

Le [chargement Spark JDBC](../scripts/ml/export_visualisation.py) complète les quatre tables existantes de réglages et de chronométrages. Les prédictions et métriques de test restent dans leurs tables d’origine. Les 132 mesures Big Data sont déjà lues par FastAPI depuis les CSV, sans copie supplémentaire. Les données temporelles relèvent d’une étape distincte.

**Prérequis.** Utiliser la racine du dépôt, les services actifs, l’image Spark et les archives sous `data`. Les publications historiques des deux tâches dans Hive doivent être complètes. Sur une installation neuve, le [DDL](../scripts/ml/sql/create_postgres_tables.sql) inclut le schéma cible. Pour l’ancien schéma à douze colonnes, le script applique la [migration](../scripts/ml/migrations/visualisation_postgres.sql) dans la même transaction JDBC. Elle refuse une table de réglages de classification déjà alimentée. Ne pas exécuter ce fichier de migration séparément.

```powershell
$data = (Resolve-Path .\data).Path
docker compose run --rm --no-deps -e POSTGRES_PASSWORD -e TZ=UTC -v "${data}:/opt/results:ro" spark `
    /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1g `
    --driver-class-path /opt/spark/hive-client/postgresql-42.7.8.jar `
    /opt/project/scripts/ml/export_visualisation.py
if ($LASTEXITCODE -ne 0) { throw 'Export interrompu' }
```

Pour vérifier sans écriture après le premier export, ajouter `--verify-only` à la fin de la ligne contenant `export_visualisation.py`. Le mode lecture seule ne crée ni ne migre de table. Le script réutilise les lecteurs d’archives de classification et de régression, compare les lignes historiques avec Hive et ajoute les chronométrages de sauvegarde disponibles pour les deux identifiants connus. Chaque série de sauvegarde doit être absente ou complète. Les clés bloquent les doublons. Une différence détectée par `EXCEPT ALL` dans un sens ou dans l’autre annule la transaction entière. Les autres expériences restent hors périmètre.

**Lecture des graphiques**

- Classification, validation — `hyperparams-` désigne 92 essais et `thresholds-` désigne 272 évaluations. `evaluation_scope` sépare `specialized`, `global` (16 scores) et `global_by_dataset` (32 détails). La clé inclut le seuil et le jeu. Seuls les 92 essais possèdent une AUC de validation. Les dates inconnues et AUC absentes restent NULL. Les colonnes `tn, fp, fn, tp` alimentent la matrice. Les 17 seuils d’un ajustement partagent un seul chronométrage.
- Classification, test — filtrer `nasa-test-global-gbt-20261212:%`, puis distinguer `specialized` et `global`. Utiliser les classes réelles et prédites pour la matrice. Les temps `model-save:final-20261212:%` décrivent les réentraînements, jamais le test historique.
- Régression — filtrer `lot1_v1` et les approches A et B. Les 32 synthèses donnent notamment les RMSE avant et après optimisation. Les paramètres manquants restent NULL. Les 64 chronométrages distinguent validation et test (`val_pred_sec`, `test_pred_sec`). Un même ajustement B est présenté pour quatre jeux de test. Compter son entraînement une seule fois par modèle et variante. Les cinq mesures `regression-save-20261212` restent séparées.
- Les prédictions finales de référence portent sur 707 moteurs par approche. Ne pas joindre les essais ou les seuils directement aux prédictions moteur. Ne jamais substituer zéro à une mesure absente.

**Contrôle des volumes et des doublons**

```powershell
$sql = @'
SELECT 'classification_tuning' AS source,count(*) AS lignes,count(*)-count(DISTINCT (experiment_id,dataset,trial_id,threshold,evaluation_scope)) AS doublons FROM classification_tuning
UNION ALL SELECT 'classification_benchmarks',count(*),count(*)-count(DISTINCT experiment_id) FROM classification_benchmarks
UNION ALL SELECT 'regression_tuning',count(*),count(*)-count(DISTINCT (experiment_id,trial_id)) FROM regression_tuning
UNION ALL SELECT 'regression_benchmarks',count(*),count(*)-count(DISTINCT experiment_id) FROM regression_benchmarks;
'@
docker compose exec -T postgres psql -X -v ON_ERROR_STOP=1 -U maintenance_admin -d predictive_maintenance -c $sql
```

Le poste de référence contient 626 lignes complémentaires, dont 616 issues des campagnes historiques et 10 chronométrages de sauvegarde. Les quatre contrôles retournent zéro doublon. Une seconde publication a ajouté zéro ligne dans les quatre tables. Sans les sauvegardes dans Hive, les deux tables de chronométrages contiennent respectivement 108 et 64 lignes.

### Rapprochement PostgreSQL en lecture seule

La clé commune est le jeu, le moteur, le dernier cycle et l’approche. La jointure complète détecte aussi un moteur absent de l’un des deux lots. Le contrôle compare les vérités terrain. Il ne suppose pas que les deux modèles produisent toujours des prédictions concordantes.

```powershell
$sql = @'
SELECT 'classification' AS tache,(SELECT count(*) FROM classification_metrics) AS metriques,
 (SELECT count(*) FROM classification_predictions) AS predictions,
 (SELECT count(*) FROM classification_benchmarks) AS benchmarks,(SELECT count(*) FROM classification_tuning) AS tuning
UNION ALL SELECT 'regression',(SELECT count(*) FROM regression_metrics),(SELECT count(*) FROM regression_predictions),
 (SELECT count(*) FROM regression_benchmarks),(SELECT count(*) FROM regression_tuning);
WITH c AS (
 SELECT dataset,engine_id,cycle,failure_risk_actual,
 CASE split_part(experiment_id,':',3) WHEN 'specialized' THEN 'A' WHEN 'global' THEN 'B' END AS approach
 FROM classification_predictions WHERE experiment_id LIKE 'nasa-test-global-gbt-20261212:%'
), r AS (
 SELECT dataset,engine_id,cycle,approach,rul_actual FROM regression_predictions WHERE run_id='lot1_v1'
)
SELECT dataset,approach,count(*) AS lignes,count(DISTINCT engine_id) AS moteurs,
 count(*) FILTER (WHERE c.engine_id IS NULL OR r.engine_id IS NULL OR c.failure_risk_actual IS NULL
 OR r.rul_actual IS NULL OR c.failure_risk_actual IS DISTINCT FROM (r.rul_actual <= 30)::int) AS anomalies
FROM c FULL JOIN r USING(dataset,approach,engine_id,cycle)
GROUP BY dataset,approach ORDER BY 1,2;
'@
docker compose exec -T postgres psql -X -v ON_ERROR_STOP=1 -U maintenance_admin -d predictive_maintenance -c $sql
if ($LASTEXITCODE -ne 0) { throw 'Contrôle PostgreSQL interrompu' }
```

Résultat vérifié pour chacune des approches A (spécialisée) et B (globale) : 100, 259, 100 et 248 moteurs distincts, de FD001 à FD004. Le nombre de lignes égale le nombre de moteurs dans chaque groupe. Les 1 414 correspondances présentent zéro anomalie. Il y a 707 moteurs distincts par couple jeu-moteur, chacun représenté deux fois.

## Organisation des scripts et contrôles

Depuis la racine du dépôt, Docker Compose monte `scripts/` sous `/opt/project/scripts`. Conserver toute cette arborescence pour que Python puisse résoudre les imports entre les deux pipelines.

1. **Installation neuve** — utiliser [les deux scripts de création](../scripts/ml/sql/) selon les commandes ci-dessous. Chacun définit quatre tables par tâche ML.
2. **Ancienne installation** — vérifier les colonnes existantes avant de consulter [les migrations](../scripts/ml/migrations/) et la [procédure de régression](12_integration_regression.md). Les migrations concernent uniquement les quatre tables de régression. Ne pas rejouer le `ADD COLUMNS` Hive sur un schéma déjà à jour.
3. **Contrôles des entrées** — [check_feature_parity.py](../scripts/11_classification/check_feature_parity.py) fournit aussi le calcul des empreintes aux scripts de classification. [check_regression_inputs.py](../scripts/12_ml_regression/check_regression_inputs.py) réutilise ce calcul et vérifie les entrées du lot historique. Le script de sauvegarde de régression importe ce contrôle depuis le même dossier.
4. **Restitution** — après publication et contrôle des données Hive, utiliser les exports historiques de [classification](../scripts/11_classification/export_classification_to_postgres.py) et de [régression](../scripts/12_ml_regression/export_regression_to_postgres.py). Ce dernier est distinct du script original `export_regression_postgres.py` conservé avec les sources du transfert.

Contrôle de la restructuration en PowerShell, sans exécuter de requête ni créer de session Spark. Les deux fichiers de création doivent chacun contenir 8 instructions de création de table et les deux migrations chacune 4 modifications de table.

```powershell
docker compose --profile "*" config --quiet
Get-ChildItem scripts/ml -Recurse -Filter '*.sql' | ForEach-Object {
    $statements = Select-String -LiteralPath $_.FullName -Pattern '^(CREATE|ALTER) TABLE '
    "$($_.Name)  $($statements.Count)"
}
docker run --rm --pull=never --network none --read-only --mount "type=bind,source=$($PWD.Path)\scripts,target=/opt/project/scripts,readonly" --entrypoint python3 predictive-maintenance-spark:4.0.1 -B -c "import sys,glob,importlib; sys.path.extend(glob.glob('/opt/spark/python/lib/*.zip')); sys.path.insert(0,'/opt/project/scripts/12_ml_regression'); import save_final_regression_models,export_regression_to_postgres,check_regression_inputs; print('regression OK'); sys.path.insert(0,'/opt/project/scripts/11_classification'); import export_classification_to_postgres,check_feature_parity,evaluate_final,publish_experiments_to_hive,tune_global_classifier; print('classification OK')"
```

Le test d’import suppose que l’image Spark locale existe. Il utilise Python sans écrire de cache, sans accès réseau et avec un montage en lecture seule. Pour contrôler les archives et les sources originales, suivre le [contrôle des empreintes](../data/README.md).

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

## Classification — contrat du 12 décembre 2026

Le premier export PostgreSQL couvre uniquement les métriques et prédictions de `nasa-test-global-gbt-20261212`. Les deux durées de `classification_metrics` acceptent NULL car les CSV finaux ne les mesurent pas. Les temps d’un futur réentraînement appartiennent à une autre exécution. L’export de visualisation complète ensuite `classification_tuning` avec les essais détaillés de Hive.

Dans Hive, une ligne de `model_tuning` représente une évaluation. La clé logique est `(experiment_id, dataset, trial_id, threshold, evaluation_scope)`. Spark devra contrôler son unicité. Pour les archives de validation, construire un identifiant stable par phase, exécution source, périmètre d’entraînement, algorithme et essai. Réutiliser cet identifiant dans `model_benchmarks` pour le même entraînement, sans inclure le seuil. Conserver les identifiants des tests finaux.

- `specialized` désigne les 92 essais d’hyperparamètres et les 272 évaluations de seuils par jeu.
- `global` désigne les 16 scores agrégés avec `dataset=GLOBAL`.
- `global_by_dataset` désigne les 32 scores du modèle global ventilés sur FD001 à FD004.

Conserver les paramètres en JSON. Utiliser `metric_name=recall` et `metric_value=recall`. Renseigner `is_best` selon la sélection documentée de la phase, jamais à partir du test. Une valeur inconnue (AUC, date UTC, sélection ou durée) reste NULL. Les 17 seuils d’un même entraînement spécialisé partagent un seul chronométrage. Les 412 évaluations et 108 chronométrages historiques sont des volumes attendus avant import.

### Migration du poste existant

La création initiale utilise les scripts ci-dessous. Sur une table Hive existante, `CREATE TABLE IF NOT EXISTS` ne met pas à jour les colonnes. Exécuter le DESCRIBE de contrôle avant migration. Appliquer ce bloc **une seule fois**, uniquement si la table possède les 12 colonnes d’origine et se termine par `is_best`. Sur ce poste la migration est déjà faite.

```powershell
@'
ALTER TABLE cmapss_ml_classification.model_tuning ADD COLUMNS (
    evaluation_scope STRING, threshold DOUBLE, accuracy DOUBLE, `precision` DOUBLE,
    recall DOUBLE, f1_score DOUBLE, auc DOUBLE,
    tn BIGINT, fp BIGINT, fn BIGINT, tp BIGINT
);
'@ | docker compose exec -T hive-server beeline -u jdbc:hive2://localhost:10000/default -n hive -f /dev/stdin
if ($LASTEXITCODE -ne 0) { throw 'Migration Hive en erreur' }
```

PostgreSQL ne contenait pas encore `predictive_maintenance`. Le script de création ci-dessous a installé les huit tables sans toucher à `maintenance_reporting`. Sur un autre poste où la table existe déjà avec les durées obligatoires, appliquer dans `predictive_maintenance` la commande SQL suivante uniquement pour la classification.

```sql
ALTER TABLE public.classification_metrics
    ALTER COLUMN train_time_sec DROP NOT NULL,
    ALTER COLUMN prediction_time_sec DROP NOT NULL;
```

### Contrôles après installation

```powershell
docker compose exec -T hive-server beeline -u jdbc:hive2://localhost:10000/default -n hive --silent=true --outputformat=tsv2 -e "DESCRIBE cmapss_ml_classification.model_tuning;"
docker compose exec -T postgres psql -X -U maintenance_admin -d predictive_maintenance -c "SELECT table_name FROM information_schema.table_constraints WHERE table_schema='public' AND constraint_type='PRIMARY KEY' ORDER BY 1; SELECT table_name,column_name,is_nullable FROM information_schema.columns WHERE table_schema='public' AND table_name IN ('classification_metrics','regression_metrics') AND column_name IN ('train_time_sec','prediction_time_sec');"
docker compose exec -T namenode hdfs dfs -count '/warehouse/tablespace/external/hive/cmapss_ml_classification.db/*'
```

Résultats locaux du 12 décembre 2026 — 23 colonnes de tuning, huit tables PostgreSQL avec clé primaire, durées facultatives en classification et obligatoires en régression dans les tables de métriques. Volumes HDFS inchangés pour les métriques et prédictions, aucun fichier dans les deux tables à alimenter. Les avertissements SLF4J et l’absence du répertoire local `/home/hive/.beeline` n’ont empêché ni la migration ni le contrôle.

## Export historique vers PostgreSQL — étape 5

Depuis la racine du dépôt avec HDFS, Hive et PostgreSQL actifs, utiliser le pilote déjà inclus dans l’image Spark. Compose transmet le mot de passe sans le consigner dans le script. Le traitement collecte ce petit comparatif en mémoire côté pilote et utilise JDBC pour les deux tables dans une transaction unique. Les lignes existantes doivent correspondre à Hive sur toutes les colonnes. Toute divergence provoque une annulation. Les dates restent en UTC.

```powershell
docker compose run --rm --no-deps -e POSTGRES_PASSWORD -e TZ=UTC spark `
    /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1g `
    --driver-class-path /opt/spark/hive-client/postgresql-42.7.8.jar `
    /opt/project/scripts/11_classification/export_classification_to_postgres.py
if ($LASTEXITCODE -ne 0) { throw 'Export PostgreSQL interrompu' }
```

Le 12 décembre 2026, la première exécution a ajouté 8 métriques et 1 414 prédictions. La seconde a confirmé leur égalité intégrale avec Hive et ajouté zéro ligne. Les durées historiques restent NULL. Les mesures de réentraînement `model-save` sont diffusées séparément via `classification_benchmarks`.

### Vérification en lecture seule

```powershell
@'
SELECT split_part(experiment_id, ':', 1) AS source,
       count(*) AS metrics, count(DISTINCT experiment_id) AS ids,
       count(train_time_sec) + count(prediction_time_sec) AS timings
FROM classification_metrics GROUP BY 1;

SELECT split_part(p.experiment_id, ':', 1) AS source,
       split_part(p.experiment_id, ':', 3) AS scope,
       count(*) AS predictions,
       count(DISTINCT (p.experiment_id, engine_id, cycle)) AS unique_keys,
       sum(failure_risk_actual) AS at_risk,
       sum(failure_risk_actual * failure_risk_predicted) AS detected,
       count(*) FILTER (WHERE m.experiment_id IS NULL) AS orphans
FROM classification_predictions p LEFT JOIN classification_metrics m USING (experiment_id)
GROUP BY 1,2 ORDER BY 1,2;
'@ | docker compose exec -T postgres psql -X -v ON_ERROR_STOP=1 -U maintenance_admin -d predictive_maintenance
```

Résultat local — seule source `nasa-test-global-gbt-20261212`, huit identifiants distincts, 707 clés uniques par périmètre, aucune prédiction orpheline. Sur 159 cas positifs, le GBT historique en détecte 142 et les spécialistes 140.

## Créer les tables sur Windows

Depuis PowerShell à la racine du dépôt :

```powershell
docker compose up -d --wait --wait-timeout 300 hive-server
if ($LASTEXITCODE -ne 0) { throw 'HiveServer2 ne répond pas.' }

Get-Content -Raw .\scripts\ml\sql\create_hive_tables.sql |
    docker compose exec -T hive-server beeline -u jdbc:hive2://localhost:10000/default -n hive -f /dev/stdin
if ($LASTEXITCODE -ne 0) { throw 'La création des tables Hive a échoué.' }

Get-Content -Raw .\scripts\ml\sql\create_postgres_tables.sql |
    docker compose exec -T postgres psql -U maintenance_admin -d postgres -f -
if ($LASTEXITCODE -ne 0) { throw 'La création des tables PostgreSQL a échoué.' }
```

Les scripts peuvent être relancés. Le script PostgreSQL crée la base si elle manque sur un volume existant. Il conserve les bases PostgreSQL déjà utilisées par le projet.

Pour contrôler les schémas :

```powershell
docker compose exec -T hive-server beeline -u jdbc:hive2://localhost:10000/default -n hive -e "SHOW TABLES IN cmapss_ml_regression; SHOW TABLES IN cmapss_ml_classification;"
docker compose exec -T postgres psql -U maintenance_admin -d predictive_maintenance -c "\dt"
```

Attendre quatre tables dans chaque base Hive et huit tables dans `predictive_maintenance`. La création des schémas ne charge aucune archive. Le comparateur React utilise actuellement un CSV. L’adaptation de la visualisation ML constitue une étape distincte.

## Vérifications réalisées lors de l’intégration

Spark a créé les deux bases de résultats et les huit tables Parquet dans un catalogue Hive de test. PostgreSQL a créé la base et ses huit tables dans un conteneur temporaire. Une seconde exécution du script PostgreSQL a confirmé que les mêmes tables restent en place.

Le test des features sur des données simulées a confirmé les valeurs de Range et Trend pour des fenêtres de 2 et 5 cycles, les 171 entrées ML et la relecture des tables Parquet à 175 colonnes. Sur les quatre jeux NASA, les contrôles locaux ont ensuite vérifié les empreintes disponibles et la cohérence des cibles. Le transfert de régression ne contient pas les empreintes complètes du poste source.
