# Étape 11 — Classification du risque de panne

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

$outputRoot = Join-Path (Get-Location).Path 'data\classification'
New-Item -ItemType Directory -Path $outputRoot -Force | Out-Null
$runName = "fd001-tuning-$(Get-Date -Format yyyyMMdd-HHmmss)"
$job = '/opt/spark/bin/spark-submit --master local[2] --driver-memory 1g /opt/project/scripts/11_classification/tune_classifiers.py --output-dir /opt/results/' + $runName
docker compose run --rm --no-deps -v "${outputRoot}:/opt/results" spark bash -ec $job
if ($LASTEXITCODE -ne 0) { throw 'L’optimisation FD001 a échoué.' }
```

Le dossier `data/classification/<nom-exécution>` doit contenir `trials.csv` avec 23 lignes et `comparison.csv` avec huit lignes, une référence et une sélection par modèle. Les CSV contiennent les paramètres, les empreintes des partitions, les durées, les cellules de la matrice de confusion et les métriques de validation. Chaque CSV est mis à jour par remplacement atomique au cours du traitement. En cas d’arrêt, les lignes déjà écrites restent consultables.

### Provenance de l’exécution initiale

L’exécution initiale utilise Spark 4.0.1 et un catalogue Hive local. La table d’entraînement a été reconstruite avec `build_train_targets` (horizon de 30 cycles) et `add_temporal_features` (fenêtre de 5 cycles). Le TXT source comporte 20 631 observations pour 100 moteurs. Son empreinte SHA-256 est `963b5e22825b34d8b21c69e1aeb4af3e647050eb672ee8834ba4b5d91d2de0f8`. [Copie publique du fichier d’entraînement FD001](https://github.com/edwardzjl/CMAPSSData/blob/ed40e40e38f95fcfb84a8f48972a3f22a46fbb1d/train_FD001.txt)

Les partitions obtenues contiennent 16 342 lignes pour 80 moteurs d’entraînement et 4 289 lignes pour 20 moteurs de validation. Leurs empreintes correspondent aux journaux du comparatif FD001. Les résultats publiés proviennent des exécutions sur l’infrastructure du projet. Chaque jeu dispose de 23 essais, de huit lignes avant/après et d’un manifeste d’entrée. [Résultats FD001 à FD004](../data/classification/)

### Vérifier la parité avec la table Hive du projet

Le [manifeste FD001](../data/classification/FD001-20261212-003217/input-fingerprint.json) de l’exécution sur Hive est identique au manifeste calculé à partir du Parquet de l’exécution initiale. Il contient une empreinte des clés triées et une empreinte pour chaque colonne d’entrée et pour `failure_risk`. Le script contrôle aussi l’ordre des variables, l’unicité des clés et les valeurs invalides. Les empreintes des variables portent sur les valeurs encodées en double précision, sans arrondi. Toute divergence bloque la comparaison et indique les colonnes concernées lorsque les clés correspondent.

Depuis le dépôt sur le poste qui héberge les tables Hive, monter le dossier des résultats en lecture seule et exécuter le contrôle.

```powershell
$results = (Resolve-Path .\data\classification).Path
docker compose up -d --wait --wait-timeout 300 hive-metastore
if ($LASTEXITCODE -ne 0) { throw 'Le démarrage de Hive a échoué.' }

$job = '/opt/spark/bin/spark-submit --master local[2] --driver-memory 1g /opt/project/scripts/11_classification/check_feature_parity.py /opt/results/FD001-20261212-003217/input-fingerprint.json'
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
    $output = "thresholds-$stamp/$dataset"
    "/opt/spark/bin/spark-submit --master local[2] --driver-memory 1g /opt/project/scripts/11_classification/tune_thresholds.py --dataset $dataset --run-dir /opt/results/$source --output-dir /opt/results/$output"
}
docker compose run --rm --no-deps -v "${root}:/opt/results" spark bash -ec ($jobs -join '; ')
if ($LASTEXITCODE -ne 0) { throw 'Optimisation des seuils interrompue.' }
```

Pour chaque jeu, vérifier que `threshold-trials.csv` contient 68 lignes et que `threshold-comparison.csv` en contient huit. Comparer le rappel et les faux négatifs avant/après, puis contrôler les écarts de précision et de F1. En cas de différence avec la matrice archivée à 0,50, le script la signale et compare les seuils aux métriques recalculées sur les mêmes probabilités.

Les résultats de référence de cette étape proviennent de l’exécution sur l’infrastructure du projet. Le comparatif global rassemble les 32 lignes des quatre fichiers avant/après. Les CSV détaillés conservent les 272 évaluations individuelles. [Résultats de validation des seuils](../data/classification/thresholds-20261212-094750/)

## Évaluation finale sur le test NASA et comparaison globale

Les choix ci-dessous proviennent des [résultats de validation des seuils](../data/classification/thresholds-20261212-094750/threshold-comparison.csv).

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
$run = 'test-final-' + (Get-Date -Format yyyyMMdd-HHmmss)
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

Les spécialistes détectent 140 des 159 moteurs à risque, soit un rappel global de 88,05 %. La régression logistique globale en détecte 134, soit 84,28 %. Sur FD002, son F1 est supérieur à celui de l’arbre spécialisé, avec un faux négatif de plus. [Comparatif final](../data/classification/test-final/comparison.csv) · [Prédictions par jeu](../data/classification/test-final/)

## Publier l’évaluation finale dans Hive

Le script de publication relit les CSV vérifiés, contrôle les effectifs par jeu et recalcule les matrices de confusion. Il alimente les tables Parquet `cmapss_ml_classification.model_metrics` et `model_predictions` définies dans le [contrat de résultats](11_contrat_resultats_ml.md). Le suffixe de `experiment_id` distingue les spécialistes du modèle global. Les durées restent nulles pour les CSV qui ne les enregistrent pas. Une relance avec le même identifiant et la même date vérifie les lignes déjà présentes et ajoute seulement les expériences absentes. Utiliser un identifiant distinct pour une nouvelle exécution.

Depuis PowerShell avec Docker Desktop démarré, construire l’image Spark uniquement si elle doit être mise à jour. Créer les tables avec le SQL du projet, puis publier les CSV archivés. Pour une exécution personnelle, remplacer les valeurs de `$source`, `$run` et `$experimentDate` par celles de cette exécution.

```powershell
docker compose build spark
if ($LASTEXITCODE -ne 0) { throw 'Construction Spark échouée.' }

docker compose up -d --wait --wait-timeout 300 hive-server
if ($LASTEXITCODE -ne 0) { throw 'Démarrage Hive échoué.' }

Get-Content -Raw .\scripts\ml\create_hive_tables.sql |
    docker compose exec -T hive-server beeline -u jdbc:hive2://localhost:10000/default -n hive -f /dev/stdin
if ($LASTEXITCODE -ne 0) { throw 'Création des tables Hive échouée.' }

$root = (Resolve-Path .\data\classification).Path
$source = 'test-final'
$run = 'nasa-test-final-20261212'
$experimentDate = '2026-12-12T10:11:00Z'

docker compose run --rm --no-deps -e HADOOP_USER_NAME=hive -v "${root}:/opt/results:ro" spark `
    /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1g `
    /opt/project/scripts/11_classification/publish_final_to_hive.py `
    --source "/opt/results/$source" --run-id $run --experiment-date $experimentDate
if ($LASTEXITCODE -ne 0) { throw 'Publication Hive interrompue.' }
```

Le premier passage doit afficher **8 lignes de métriques** et **1 414 prédictions** vérifiées (707 moteurs évalués par deux modèles). Relancer la dernière commande doit conserver ces effectifs et indiquer zéro nouvelle expérience. L’export PostgreSQL peut ensuite s’appuyer sur ces tables Hive.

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
$validate = "/opt/spark/bin/spark-submit --master local[2] --driver-memory 2g /opt/project/scripts/11_classification/tune_global_classifier.py --results-dir /opt/results --output-dir /opt/results/$run/validation"
$test = "/opt/spark/bin/spark-submit --master local[2] --driver-memory 2g /opt/project/scripts/11_classification/evaluate_final.py --results-dir /opt/results --global-selection /opt/results/$run/validation/selected-model.json --output-dir /opt/results/$run/test"
docker compose run --rm --no-deps -v "${root}:/opt/results" spark bash -ec ($validate + '; ' + $test)
if ($LASTEXITCODE -ne 0) { throw 'Comparaison du modèle global interrompue.' }

Import-Csv (Join-Path $root "$run/test/comparison.csv") |
    Format-Table dataset, scope, model_name, threshold, recall, precision, f1_score, fn
```

L’exécution de référence utilise Spark 4.0.1 et un catalogue Hive local avec les empreintes d’entraînement vérifiées. Les 16 évaluations des seuils et les matrices par jeu sont archivées. La configuration retenue est le GBT de profondeur 5, avec 50 itérations et un pas de 0,1, au seuil de 0,35. [Résultats de validation](../data/classification/global-validation/) · [Comparaison finale et prédictions par jeu](../data/classification/global-test-final/)
