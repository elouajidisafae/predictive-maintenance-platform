# Étape 11 — Classification du risque de panne

## Choisir le parcours

- **Lire les résultats historiques** — consulter la [synthèse méthodologique](synthese-classification.md) et les [archives classées par phase](../data/README.md). Les commandes ci-dessous lisent les CSV sans Spark.
- **Restaurer les résultats sur un poste neuf** — créer les tables du [contrat ML](11_contrat_resultats_ml.md), publier les deux comparatifs NASA avec leurs identifiants respectifs, puis les archives de validation. Pour PostgreSQL, exporter uniquement le second comparatif. La restauration des résultats ne nécessite aucun ajustement.
- **Reproduire les expérimentations** — les sections d’entraînement et d’optimisation décrivent le protocole original. Les lecteurs de référence utilisent des noms d’exécutions figés. Une nouvelle campagne doit garder ses propres dossiers et configurations. Une nouvelle exécution ne remplace pas automatiquement les références consommées par les scripts.

### Contrôle local des trois phases

```powershell
$base = 'data/classification'
Get-ChildItem "$base/02_hyperparametres" -Directory | ForEach-Object {
    $trials = Import-Csv -LiteralPath (Join-Path $_.FullName 'trials.csv')
    "$($_.Name)  $($trials.Count) essais"
}
$seuils = Get-ChildItem "$base/03_seuils" -Recurse -Filter 'threshold-trials.csv'
@(Import-Csv -LiteralPath $seuils.FullName).Count
Import-Csv "$base/04_validation_globale/global-validation/finalists.csv" |
    Format-Table model_name,threshold,recall,precision,f1_score,fn
$test = Import-Csv "$base/05_evaluations_finales/global-test-final/comparison.csv"
$test | Group-Object scope | ForEach-Object {
    $_.Name
    $_.Group | Measure-Object -Property tp,fn,fp,tn -Sum | Select-Object Property,Sum
}
```

Les 92 configurations spécialisées, les 272 évaluations de seuil et les 16 évaluations globales concernent la validation sur des cycles. Les quatre finalistes globaux proviennent de ces 16 évaluations. Les 32 lignes détaillées par jeu ne représentent pas 32 entraînements supplémentaires.

Sur le **test NASA historique**, chaque moteur ne contribue qu’une fois par approche. La somme des matrices par jeu donne les résultats suivants, également vérifiés à partir des prédictions individuelles.

| Approche | VP | FN | FP | VN | Rappel | Précision |
|---|---:|---:|---:|---:|---:|---:|
| Spécialistes | 140 | 19 | 30 | 518 | 88,05 % | 82,35 % |
| GBT global | 142 | 17 | 27 | 521 | 89,31 % | 84,02 % |

Les deux gains observés sont deux risques détectés en plus et trois fausses alertes en moins. Le seuil global de 0,35 avait été choisi sur validation. Le test ne sert pas à le modifier. Pour le réentraînement de sauvegarde, le GBT retrouve 141 cas à risque. Les écarts par jeu figurent en fin de guide.

La première expérience entraîne une régression logistique Spark ML pour prédire `failure_risk`. La classe positive indique une RUL réelle de **30 cycles ou moins**. Le seuil de décision du modèle est une probabilité de **0,5**. Il intervient après le calcul des probabilités.

## Préparer la session Spark

Après une mise à jour du Dockerfile Spark, lancer `docker compose build spark` une fois. L’image contient NumPy 1.26.4. Démarrer ensuite Hive avec `docker compose up -d --wait --wait-timeout 300 hive-metastore`, qui démarre aussi ses dépendances. Les commandes Spark utilisent `--no-deps` pour réutiliser les services actifs.

## Protocole de référence

- **Entrée** — `cmapss_features.fd001_w5_h30_train_features`, produite à l’étape 10 avec une fenêtre de 5 cycles et un horizon de 30 cycles.
- **Variables** — 171 entrées explicites. Trois réglages opérationnels, 21 capteurs bruts et 147 variables temporelles. `engine_id` et `cycle` identifient les observations. `rul` et `failure_risk` sont des cibles. Ces quatre colonnes sont exclues du vecteur de caractéristiques.
- **Découpage** — 80 moteurs pour l’apprentissage et 20 pour la validation, avec la graine 42. Les métriques de validation portent sur tous les cycles des moteurs de validation. Le test NASA reste réservé à l’évaluation finale au dernier cycle observé de chaque moteur.
- **Modèle** — régression logistique binaire avec 100 itérations maximum, sans régularisation ni optimisation des hyperparamètres pour ce premier point de référence.

## Lancer le premier essai

Depuis PowerShell, à la racine du dépôt et avec Docker Desktop démarré :

```powershell
docker compose up -d --wait --wait-timeout 300 hive-metastore
if ($LASTEXITCODE -ne 0) { throw 'Le démarrage de Hive a échoué.' }

docker compose run --rm --no-deps spark /opt/spark/bin/spark-submit `
    --master 'local[2]' --driver-memory 1g `
    /opt/project/scripts/11_classification/train_classifier.py `
    --dataset FD001 --feature-tag w5_h30 --model logistic_regression --seed 42
```

## Lire la sortie

Le script doit afficher **171 variables**, **80 moteurs et 16 342 lignes d’apprentissage**, puis **20 moteurs et 4 289 lignes de validation**. La matrice de confusion présente les classes réelles en lignes et les prédictions en colonnes. Ses quatre cases doivent totaliser **4 289**.

Pour interpréter la performance, comparer l’accuracy à celle d’une règle qui prédit toujours la classe majoritaire. La précision, le rappel et le F1 concernent la classe positive. Les **faux négatifs** comptent les cas de panne proche classés à tort comme non imminents. La ROC AUC utilise le score du modèle avant application du seuil de 0,5. Les durées affichées mesurent l’ajustement du modèle et la matérialisation des prédictions sur les vecteurs déjà préparés.

Ce premier essai affiche les résultats dans le terminal. La persistance dans `cmapss_ml_classification` et l’évaluation sur le test NASA seront traitées lors de la comparaison des modèles. [Contrat commun des résultats ML](11_contrat_resultats_ml.md)

## Comparer les quatre modèles sur FD001

Les essais de référence partagent la table FD001, les 171 variables, le découpage par moteur et la graine 42. Les résultats restent au stade de la validation.

| Option `--model` | Modèle Spark ML | Configuration initiale |
|---|---|---|
| `logistic_regression` | Régression logistique | 100 itérations maximum, régularisation 0, seuil de probabilité 0,5 |
| `decision_tree` | Arbre de décision | Profondeur maximale 5 |
| `random_forest` | Forêt aléatoire | 20 arbres, profondeur maximale 5 |
| `gbt` | Arbres boostés par gradient | 20 itérations maximum, profondeur maximale 5, pas 0,1 |

Après le démarrage du métastore, exécuter les modèles l’un après l’autre depuis PowerShell.

```powershell
foreach ($model in 'logistic_regression', 'decision_tree', 'random_forest', 'gbt') {
    docker compose run --rm --no-deps spark /opt/spark/bin/spark-submit `
        --master 'local[2]' --driver-memory 1g `
        /opt/project/scripts/11_classification/train_classifier.py `
        --dataset FD001 --feature-tag w5_h30 --model $model --seed 42
    if ($LASTEXITCODE -ne 0) { throw "L'essai $model a échoué." }
}
```

Pour chaque modèle, vérifier que le journal affiche 80 moteurs d’apprentissage, 20 moteurs de validation et 4 289 prédictions. Comparer le F1, le rappel, les faux négatifs et la ROC AUC de la classe positive, ainsi que les temps d’exécution. Ces paramètres sont les points de départ pour une prochaine étape d’optimisation.

## Mesurer l’apport des variables temporelles sur FD001 à FD004

Les deux variantes lisent la même table Hive `cmapss_features.fd001_w5_h30_train_features` et utilisent la même cible `failure_risk` (RUL ≤ 30 cycles). L’option `--feature-set raw` sélectionne uniquement les 3 réglages opérationnels et les 21 capteurs. L’option `--feature-set temporal` ajoute les 147 variables temporelles et reste la valeur par défaut. Pour chaque modèle, la graine 42 et les hyperparamètres de référence sont identiques entre les variantes.

Depuis PowerShell, démarrer le métastore, puis lancer les huit essais dans le même conteneur.

```powershell
docker compose up -d --wait --wait-timeout 300 hive-metastore
if ($LASTEXITCODE -ne 0) { throw 'Le démarrage de Hive a échoué.' }

$job = 'for model in logistic_regression decision_tree random_forest gbt; do for features in raw temporal; do /opt/spark/bin/spark-submit --master local[2] --driver-memory 1g /opt/project/scripts/11_classification/train_classifier.py --dataset FD001 --feature-tag w5_h30 --window 5 --model $model --feature-set $features --seed 42; done; done'
docker compose run --rm --no-deps spark bash -ec $job
if ($LASTEXITCODE -ne 0) { throw 'Le comparatif FD001 a échoué.' }
```

Attendre huit lignes de fin d’essai. Vérifier que chaque mode `raw` affiche 24 entrées et que chaque mode `temporal` en affiche 171. Les huit essais doivent afficher les mêmes effectifs et la même empreinte pour chaque partition (`Training SHA-256` et `Validation SHA-256`). Chaque empreinte repose sur les triplets triés `(engine_id, cycle, failure_risk)`, ce qui contrôle l’identité des observations et de leurs étiquettes. Pour chaque modèle, comparer le F1, le rappel, les faux négatifs et les temps d’entraînement et de prédiction.

### Reproduire le comparatif sur FD002, FD003 et FD004

Avec Hive démarré et les trois tables `cmapss_features.fd00N_w5_h30_train_features` disponibles pour `N = 2, 3, 4`, lancer les jeux l’un après l’autre depuis PowerShell. Réutiliser la variable `$job` du bloc ci-dessus.

```powershell
foreach ($dataset in 'FD002', 'FD003', 'FD004') {
    $datasetJob = $job.Replace('--dataset FD001', "--dataset $dataset")
    docker compose run --rm --no-deps spark bash -ec $datasetJob
    if ($LASTEXITCODE -ne 0) { throw "Le comparatif $dataset a échoué." }
}
```

Le total attendu est de 24 essais, soit huit par jeu. Vérifier les empreintes et les effectifs à l’intérieur de chaque jeu. Pour chaque couple jeu et modèle, calculer l’écart de F1 et de rappel en soustrayant le score `raw` du score `temporal`, puis relever les temps et les faux négatifs des deux variantes.

## Optimiser les hyperparamètres sur FD001

La recherche utilise la table `cmapss_features.fd001_w5_h30_train_features`, les 171 variables, la graine 42 et le même découpage par moteur que le comparatif. Une probabilité de risque strictement supérieure à 0,5 donne la classe positive. Les deux partitions de vecteurs sont mises en cache une seule fois. Les temps de chaque essai couvrent l’entraînement et la matérialisation des prédictions de validation.

| Modèle | Grille | Configurations |
|---|---|---:|
| Régression logistique | Couples `(regParam, elasticNetParam)` parmi `(0, 0)`, `(0.01, 0)`, `(0.01, 0.5)`, `(0.1, 0)`, `(0.1, 0.5)` et `(0.1, 1)`, avec `maxIter=100` | 6 |
| Arbre de décision | `maxDepth` 5 ou 10 et `minInstancesPerNode` 1 ou 5 | 4 |
| Random Forest | `numTrees` 50 ou 100 et `maxDepth` 5 ou 10, avec `featureSubsetStrategy=sqrt` | 4 |
| GBT | `maxIter` 20 ou 50, `maxDepth` 3 ou 5 et `stepSize` 0,05 ou 0,1 | 8 |

Les 22 configurations de la grille et les quatre références donnent 23 entraînements distincts. Les références de la régression logistique, de l’arbre de décision et de GBT appartiennent déjà à la grille. Pour chaque modèle, la sélection maximise le rappel sous deux contraintes par rapport à la référence. La précision peut baisser de 5 points de pourcentage et le F1 de 2 points au maximum. À rappel égal, le F1 puis la précision départagent les configurations. La référence reste candidate. L’évaluation finale sur `test_FD001` et `RUL_FD001` intervient après la sélection.

Depuis PowerShell, à la racine du dépôt, monter un dossier local pour conserver les CSV après l’arrêt du conteneur.

```powershell
docker compose up -d --wait --wait-timeout 300 hive-metastore
if ($LASTEXITCODE -ne 0) { throw 'Le démarrage de Hive a échoué.' }

$outputRoot = Join-Path (Get-Location).Path 'data\classification\02_hyperparametres'
New-Item -ItemType Directory -Path $outputRoot -Force | Out-Null
$runName = "fd001-tuning-$(Get-Date -Format yyyyMMdd-HHmmss)"
$job = '/opt/spark/bin/spark-submit --master local[2] --driver-memory 1g /opt/project/scripts/11_classification/tune_classifiers.py --output-dir /opt/results/' + $runName
docker compose run --rm --no-deps -v "${outputRoot}:/opt/results" spark bash -ec $job
if ($LASTEXITCODE -ne 0) { throw 'Échec de l''optimisation FD001.' }
```

Le dossier `data/classification/02_hyperparametres/<nom-exécution>` doit contenir `trials.csv` avec 23 lignes et `comparison.csv` avec huit lignes, une référence et une sélection par modèle. Les CSV contiennent les paramètres, les empreintes des partitions, les durées, les cellules de la matrice de confusion et les métriques de validation. Chaque CSV est mis à jour par remplacement atomique au cours du traitement. En cas d’arrêt, les lignes déjà écrites restent consultables.

### Provenance de l’exécution initiale

L’exécution initiale utilise Spark 4.0.1 et un catalogue Hive local. La table d’entraînement a été reconstruite avec `build_train_targets` (horizon de 30 cycles) et `add_temporal_features` (fenêtre de 5 cycles). Le TXT source comporte 20 631 observations pour 100 moteurs. Son empreinte SHA-256 est `963b5e22825b34d8b21c69e1aeb4af3e647050eb672ee8834ba4b5d91d2de0f8`. [Copie publique du fichier d’entraînement FD001](https://github.com/edwardzjl/CMAPSSData/blob/ed40e40e38f95fcfb84a8f48972a3f22a46fbb1d/train_FD001.txt)

Les partitions obtenues contiennent 16 342 lignes pour 80 moteurs d’entraînement et 4 289 lignes pour 20 moteurs de validation. Leurs empreintes correspondent aux journaux du comparatif FD001. Les résultats publiés proviennent des exécutions sur l’infrastructure du projet. Chaque jeu dispose de 23 essais, de huit lignes avant/après et d’un manifeste d’entrée. [Résultats FD001 à FD004](../data/classification/)

### Vérifier la parité avec la table Hive du projet

Le [manifeste FD001](../data/classification/02_hyperparametres/FD001-20261212-003217/input-fingerprint.json) de l’exécution sur Hive est identique au manifeste calculé à partir du Parquet de l’exécution initiale. Il contient une empreinte des clés triées et une empreinte pour chaque colonne d’entrée et pour `failure_risk`. Le script contrôle aussi l’ordre des variables, l’unicité des clés et les valeurs invalides. Les empreintes des variables portent sur les valeurs encodées en double précision, sans arrondi. Toute divergence bloque la comparaison et indique les colonnes concernées lorsque les clés correspondent.

Depuis le dépôt sur le poste qui héberge les tables Hive, monter le dossier des résultats en lecture seule et exécuter le contrôle.

```powershell
$results = (Resolve-Path .\data\classification).Path
docker compose up -d --wait --wait-timeout 300 hive-metastore
if ($LASTEXITCODE -ne 0) { throw 'Le démarrage de Hive a échoué.' }

$job = '/opt/spark/bin/spark-submit --master local[2] --driver-memory 1g /opt/project/scripts/11_classification/check_feature_parity.py /opt/results/02_hyperparametres/FD001-20261212-003217/input-fingerprint.json'
docker compose run --rm --no-deps -v "${results}:/opt/results:ro" spark bash -ec $job
if ($LASTEXITCODE -ne 0) { throw 'Parité FD001 non confirmée.' }
```

## Optimiser les seuils de classification

Le script `tune_thresholds.py` lit les quatre configurations sélectionnées dans le `comparison.csv` de chaque jeu et vérifie le manifeste `input-fingerprint.json` et le découpage de la validation. Il réentraîne chaque modèle une seule fois avec ses hyperparamètres figés et calcule ses probabilités de validation en un seul passage. Les temps de calcul des probabilités sont donc communs à tous les seuils d’un même modèle.

La grille contient **17 seuils**, de 0,10 à 0,90 par pas de 0,05, dont la référence 0,50. Un cycle est classé à risque quand sa probabilité est strictement supérieure au seuil. La sélection maximise le rappel avec une baisse maximale de 5 points de précision et de 2 points de F1 par rapport à la référence du même modèle. En cas d’égalité, le F1, puis la précision, puis la proximité de 0,50 départagent les seuils. Si deux seuils restent à égalité, le seuil le plus élevé est retenu. La référence est toujours candidate.

Les quatre jeux représentent **16 entraînements et 272 évaluations de seuil**. Les fichiers NASA `test` et `RUL` restent réservés à l’évaluation finale. Les deux CSV de chaque jeu contiennent les métriques de validation, les matrices de confusion et la référence au dossier d’optimisation des hyperparamètres.

```powershell
docker compose up -d --wait --wait-timeout 300 hive-metastore
if ($LASTEXITCODE -ne 0) { throw 'Le démarrage de Hive a échoué.' }

$root = (Resolve-Path .\data\classification).Path
$runs = [ordered]@{
    FD001 = 'FD001-20261212-003217'
    FD002 = 'FD002-20261212-001527'
    FD003 = 'FD003-20261212-001527'
    FD004 = 'FD004-20261212-001527'
}
$stamp = Get-Date -Format yyyyMMdd-HHmmss
$jobs = foreach ($dataset in $runs.Keys) {
    $source = $runs[$dataset]
    $output = "03_seuils/thresholds-$stamp/$dataset"
    "/opt/spark/bin/spark-submit --master local[2] --driver-memory 1g /opt/project/scripts/11_classification/tune_thresholds.py --dataset $dataset --run-dir /opt/results/02_hyperparametres/$source --output-dir /opt/results/$output"
}
docker compose run --rm --no-deps -v "${root}:/opt/results" spark bash -ec ($jobs -join '; ')
if ($LASTEXITCODE -ne 0) { throw 'Optimisation des seuils interrompue.' }
```

Pour chaque jeu, vérifier que `threshold-trials.csv` contient 68 lignes et que `threshold-comparison.csv` en contient huit. Comparer le rappel et les faux négatifs avant/après, puis contrôler les écarts de précision et de F1. En cas de différence avec la matrice archivée à 0,50, le script la signale et compare les seuils aux métriques recalculées sur les mêmes probabilités.

Les résultats de référence de cette étape proviennent de l’exécution sur l’infrastructure du projet. Le comparatif global rassemble les 32 lignes des quatre fichiers avant/après. Les CSV détaillés conservent les 272 évaluations individuelles. [Résultats de validation des seuils](../data/classification/03_seuils/thresholds-20261212-094750/)

## Évaluation finale sur le test NASA et comparaison globale

Les choix ci-dessous proviennent des [résultats de validation des seuils](../data/classification/03_seuils/thresholds-20261212-094750/threshold-comparison.csv).

| Jeu | Modèle spécialisé | Hyperparamètres | Seuil |
|---|---|---|---:|
| FD001 | GBT | `maxDepth=3, maxIter=20, stepSize=0.1` | 0,35 |
| FD002 | Arbre de décision | `maxDepth=10, minInstancesPerNode=5` | 0,10 |
| FD003 | GBT | `maxDepth=3, maxIter=20, stepSize=0.05` | 0,25 |
| FD004 | Régression logistique | `maxIter=100, regParam=0, elasticNetParam=0` | 0,35 |

Chaque spécialiste est réentraîné sur l’intégralité de la table d’entraînement de son jeu, après vérification de son empreinte. Le modèle global est une régression logistique fixée avant la mesure du test, avec les paramètres et le seuil de la régression logistique FD004. Il apprend sur l’union des quatre tables d’entraînement. Le jeu d’origine accompagne l’identifiant des moteurs dans l’union. Ces identifiants et la RUL réelle sont exclus du vecteur des 171 entrées.

Les cinq modèles sont évalués sur les mêmes tableaux de test pour chaque jeu. La préparation calcule les variables à partir des cycles observés, puis conserve le dernier cycle par moteur et associe la RUL NASA. Chaque modèle prédit un risque si sa probabilité dépasse son seuil. Le bilan couvre 707 moteurs distincts sur les quatre jeux et conserve les métriques ainsi que les prédictions pour la visualisation.

Depuis le dépôt, avec les huit tables Hive `w5_h30` disponibles, exécuter dans PowerShell.

```powershell
docker compose build spark
if ($LASTEXITCODE -ne 0) { throw 'Construction Spark échouée.' }

docker compose up -d --wait --wait-timeout 300 hive-metastore
if ($LASTEXITCODE -ne 0) { throw 'Démarrage Hive échoué.' }

$root = (Resolve-Path .\data\classification).Path
$run = '05_evaluations_finales/test-final-' + (Get-Date -Format yyyyMMdd-HHmmss)
docker compose run --rm --no-deps -v "${root}:/opt/results" spark `
    /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1g `
    /opt/project/scripts/11_classification/evaluate_final.py `
    --results-dir /opt/results --output-dir "/opt/results/$run"
if ($LASTEXITCODE -ne 0) { throw 'Évaluation finale interrompue.' }

Import-Csv (Join-Path $root "$run/comparison.csv") |
    Format-Table dataset, scope, model_name, threshold, recall, precision, f1_score, fn
```

Pour les sessions suivantes, reprendre avec le démarrage Hive lorsque l’image Spark est déjà à jour. Un seul conteneur et une seule session Spark traitent les quatre jeux. Le dossier horodaté contient `comparison.csv` (huit lignes) et quatre CSV de prédictions. Pour partager une exécution sur GitHub, ajouter le dossier de sortie correspondant à Git.

L’évaluation archivée a été réalisée sous Spark 4.0.1 avec un catalogue Hive local. Les empreintes des quatre tables d’entraînement correspondent aux manifestes du projet. Les tables de test ont été reconstruites à partir des fichiers `test` et `RUL` de la copie publique épinglée de NASA C-MAPSS. [Source des données](https://github.com/edwardzjl/CMAPSSData/tree/ed40e40e38f95fcfb84a8f48972a3f22a46fbb1d)

Les spécialistes détectent 140 des 159 moteurs à risque, soit un rappel global de 88,05 %. La régression logistique globale en détecte 134, soit 84,28 %. Sur FD002, son F1 est supérieur à celui de l’arbre spécialisé, avec un faux négatif de plus. [Comparatif final](../data/classification/05_evaluations_finales/test-final/comparison.csv) · [Prédictions par jeu](../data/classification/05_evaluations_finales/test-final/)

## Publier l’évaluation finale dans Hive

Le script de publication relit les CSV vérifiés, contrôle les effectifs par jeu et recalcule les matrices de confusion. Il alimente les tables Parquet `cmapss_ml_classification.model_metrics` et `model_predictions` définies dans le [contrat de résultats](11_contrat_resultats_ml.md). Le suffixe de `experiment_id` distingue les spécialistes du modèle global. Les durées restent nulles pour les CSV qui ne les enregistrent pas. Une relance avec le même identifiant et la même date vérifie les lignes déjà présentes et ajoute seulement les expériences absentes. Utiliser un identifiant distinct pour une nouvelle exécution.

Depuis PowerShell avec Docker Desktop démarré, construire l’image Spark uniquement si elle doit être mise à jour. Créer les tables avec le SQL du projet, puis publier les CSV archivés. Pour une exécution personnelle, remplacer les valeurs de `$source`, `$run` et `$experimentDate` par celles de cette exécution.

```powershell
docker compose build spark
if ($LASTEXITCODE -ne 0) { throw 'Construction Spark échouée.' }

docker compose up -d --wait --wait-timeout 300 hive-server
if ($LASTEXITCODE -ne 0) { throw 'Démarrage Hive échoué.' }

Get-Content -Raw .\scripts\ml\sql\create_hive_tables.sql |
    docker compose exec -T hive-server beeline -u jdbc:hive2://localhost:10000/default -n hive -f /dev/stdin
if ($LASTEXITCODE -ne 0) { throw 'Création des tables Hive échouée.' }

$root = (Resolve-Path .\data\classification).Path
$source = '05_evaluations_finales/test-final'
$run = 'nasa-test-final-20261212'
$experimentDate = '2026-12-12T10:11:00+00:00'

docker compose run --rm --no-deps -e HADOOP_USER_NAME=hive -v "${root}:/opt/results:ro" spark `
    /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1g `
    /opt/project/scripts/11_classification/publish_final_to_hive.py `
    --source "/opt/results/$source" --run-id $run --experiment-date $experimentDate
if ($LASTEXITCODE -ne 0) { throw 'Publication Hive interrompue.' }
```

Le premier passage doit afficher **8 lignes de métriques** et **1 414 prédictions** vérifiées (707 moteurs évalués par deux modèles). Relancer la dernière commande doit conserver ces effectifs et indiquer zéro nouvelle expérience. Le suffixe UTC explicite `+00:00` évite le rejet de `Z` par la version de `datetime.fromisoformat` du conteneur.

### Restaurer le second comparatif, référence de PostgreSQL

Sur une installation neuve, après création des tables, utiliser le dossier GBT et le second identifiant ensemble. L’horodatage correspond aux huit métriques historiques contrôlées dans PostgreSQL. Les prédictions spécialisées sont communes aux deux comparatifs. Ne pas additionner les deux lots.

```powershell
$root = (Resolve-Path .\data\classification).Path
docker compose run --rm --no-deps -e HADOOP_USER_NAME=hive -e TZ=UTC -v "${root}:/opt/results:ro" spark `
    /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1g `
    /opt/project/scripts/11_classification/publish_final_to_hive.py `
    --source /opt/results/05_evaluations_finales/global-test-final `
    --run-id nasa-test-global-gbt-20261212 --experiment-date '2026-12-12T10:38:42+00:00'
if ($LASTEXITCODE -ne 0) { throw 'Publication du comparatif GBT interrompue.' }
```

## Comparer quatre modèles globaux avec une recherche réduite

Le script `tune_global_classifier.py` reprend une configuration FD002 par algorithme, vérifie les quatre manifestes d’entrée et conserve les partitions par moteur de chaque jeu (graine 42). Il réunit **128 624 cycles de 567 moteurs** pour l’entraînement et **31 735 cycles de 142 moteurs** pour la validation. Les numéros de moteur sont interprétés dans leur jeu d’origine avant l’union. Le jeu d’origine sert au calcul des métriques par jeu. Il ne fait pas partie des 171 variables d’entrée.

Chaque modèle est entraîné une fois. Les probabilités calculées une seule fois permettent d’évaluer les quatre seuils 0,25, 0,35, 0,40 et 0,50. La sélection maximise le rappel, avec une perte maximale de 5 points de précision et de 2 points de F1 par rapport au seuil de 0,50 du même modèle. À rappel égal, le F1 puis la précision départagent les finalistes. Le fichier `selected-model.json` fixe la configuration avant la lecture du test. Les métriques globales et par jeu sont conservées dans les CSV de validation.

L’évaluation du modèle sélectionné réentraîne celui-ci une seule fois sur les quatre jeux d’entraînement complets. Elle vérifie que les moteurs, cycles finaux et étiquettes de test correspondent à l’archive des spécialistes. Les scores et prédictions des spécialistes sont repris de cette archive.

Avec l’image Spark déjà construite et Docker Desktop démarré, exécuter depuis PowerShell :

```powershell
docker compose up -d --wait --wait-timeout 300 hive-metastore
if ($LASTEXITCODE -ne 0) { throw 'Démarrage Hive échoué.' }

$root = (Resolve-Path .\data\classification).Path
$run = 'global-reduit-' + (Get-Date -Format yyyyMMdd-HHmmss)
$validate = "/opt/spark/bin/spark-submit --master local[2] --driver-memory 2g /opt/project/scripts/11_classification/tune_global_classifier.py --results-dir /opt/results --output-dir /opt/results/04_validation_globale/$run"
$test = "/opt/spark/bin/spark-submit --master local[2] --driver-memory 2g /opt/project/scripts/11_classification/evaluate_final.py --results-dir /opt/results --global-selection /opt/results/04_validation_globale/$run/selected-model.json --output-dir /opt/results/05_evaluations_finales/$run"
docker compose run --rm --no-deps -v "${root}:/opt/results" spark bash -ec ($validate + '; ' + $test)
if ($LASTEXITCODE -ne 0) { throw 'Comparaison du modèle global interrompue.' }

Import-Csv (Join-Path $root "05_evaluations_finales/$run/comparison.csv") |
    Format-Table dataset, scope, model_name, threshold, recall, precision, f1_score, fn
```

L’exécution de référence utilise Spark 4.0.1 et un catalogue Hive local avec les empreintes d’entraînement vérifiées. Les 16 évaluations des seuils et les matrices par jeu sont archivées. La configuration retenue est le GBT de profondeur 5, avec 50 itérations et un pas de 0,1, au seuil de 0,35. [Résultats de validation](../data/classification/04_validation_globale/global-validation/) · [Comparaison finale et prédictions par jeu](../data/classification/05_evaluations_finales/global-test-final/)

## Publier les archives de validation dans Hive

Depuis la racine du dépôt, avec Hive et HDFS actifs et le [schéma à 23 colonnes](11_contrat_resultats_ml.md) installé, exécuter en PowerShell une seule publication à la fois.

```powershell
$root = (Resolve-Path .\data\classification).Path
docker compose run --rm --no-deps -e HADOOP_USER_NAME=hive -v "${root}:/opt/results:ro" spark `
    /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1g `
    /opt/project/scripts/11_classification/publish_experiments_to_hive.py --results-dir /opt/results
if ($LASTEXITCODE -ne 0) { throw 'Publication Hive interrompue.' }
```

Le script suit `source_run` depuis `thresholds-20261212-094750` et lit aussi `global-validation`. Le préfixe de l’identifiant distingue les phases. Les quatre modèles globaux partagent chacun un identifiant entre les scores agrégés et les détails par jeu. `is_best` indique la sélection par algorithme à chaque phase selon les comparatifs et les finalistes. Le gagnant global reste défini dans `selected-model.json`. Le champ `optimization` vaut `after` pour la campagne, références incluses. Les dates sans heure UTC établie et les AUC absentes restent NULL.

Le 12 décembre 2026, Spark a vérifié 412 lignes de tuning (92 + 272 + 16 + 32) pour 112 expériences et 108 chronométrages (92 + 16). Les quatre entraînements globaux sans temps archivé ne produisent aucun benchmark. La seconde exécution a confirmé les mêmes lignes avec zéro nouvelle expérience dans les deux tables. Le contrôle compare toutes les colonnes dans les deux sens avec `exceptAll`. Une expérience partielle ou différente interrompt la publication avant écriture.

## Sauvegarde des cinq modèles finaux sur HDFS

Le 12 décembre 2026, le traitement a vérifié les quatre empreintes complètes, les configurations et les seuils avant cinq ajustements sur les trajectoires complètes. Le GBT global utilise 160 359 lignes. Aucun essai de sélection n’a été répété. Référence du code de départ `2f5aadb` avec le script local non commité. Le champ `git_head` désigne ce point de départ.

Dossier HDFS `/data/models/classification/w5_h30/final-20261212/{fd001,fd002,fd003,fd004,global}/`. Chaque sous-dossier contient le modèle Spark ML natif dans `model/`, le contrat d’entrée dans `manifest.json` et la comparaison par jeu dans `verification.json`. À l’inférence, assembler les 171 colonnes dans l’ordre du manifeste et appliquer strictement `probability[1] > threshold`. La prédiction par défaut de Spark ignore ce seuil métier.

Préparation initiale du nouveau dossier uniquement, avec le compte du traitement Hive.

```powershell
docker compose exec -T namenode hdfs dfs -mkdir -p /data/models/classification/w5_h30
if ($LASTEXITCODE -ne 0) { throw 'HDFS mkdir' }
docker compose exec -T namenode hdfs dfs -chown hive /data/models/classification/w5_h30
docker compose exec -T namenode hdfs dfs -ls /data/models/classification
```

Contrôle des modèles existants sans entraînement, depuis la racine du dépôt. La commande publie les temps de la première exécution sous les identifiants `model-save:final-20261212:...` après confirmation des rapports. Elle ne remplace aucune mesure antérieure. Pour reproduire la création initiale dans un environnement vierge, retirer `--verify-only`. Conserver le même identifiant lors d’une reprise et ne jamais écraser un modèle sans manifeste.

```powershell
$root = (Resolve-Path .\data\classification).Path
docker compose run --rm --no-deps -e HADOOP_USER_NAME=hive -v "${root}:/opt/results:ro" spark `
    /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 2g `
    /opt/project/scripts/11_classification/save_final_models.py --results-dir /opt/results --run-id final-20261212 --commit 2f5aadbc54db311dce56ba1bae40c0a68c109012 --verify-only
if ($LASTEXITCODE -ne 0) { throw 'Sauvegarde interrompue.' }
```

### Comparaison aux CSV global-test-final

| Jeu | Classes différentes, spécialiste | Classes différentes, GBT global |
|---|---:|---:|
| FD001 | 0 | 5 |
| FD002 | 14 | 7 |
| FD003 | 2 | 1 |
| FD004 | 0 | 3 |

Sur 159 cas à risque, les spécialistes retrouvent 140 cas au total et le GBT global 141 contre 142 dans l’archive. L’écart maximal de probabilité atteint 0,9144 pour FD002 spécialisé. Les empreintes couvrent les valeurs triées d’entraînement, sans garantir le partitionnement physique. La cause des différences reste indéterminée. Les résultats historiques gardent leur propre identité et ne doivent pas être attribués aux modèles sauvegardés.

Le premier contrôle a bloqué la publication à cause des différences avec les CSV. La reprise compare les effectifs, nombres de classes différentes, erreurs maximales et écarts de métriques du rapport. Une différence d’arrondi de l’ordre de 10⁻¹⁶ sur l’AUC entre lectures a nécessité une tolérance de 10⁻¹² pour cette seule métrique. Le temps de prédiction inclut la collecte des probabilités et classes sur vecteurs préparés, hors calcul des métriques. Pour le modèle global, c’est la somme des quatre durées.

Spark a confirmé cinq nouveaux benchmarks dans Hive. Durées d’entraînement en secondes pour FD001 à FD004 puis GLOBAL — 17,544 / 7,338 / 7,164 / 12,391 / 105,671. Les métriques et prédictions historiques sont restées intactes.
