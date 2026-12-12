# Étape 11 — Classification du risque de panne

La première expérience entraîne une régression logistique Spark ML pour prédire `failure_risk`. La classe positive indique une RUL réelle de **30 cycles ou moins**. Le seuil de décision du modèle est une probabilité de **0,5**. Il intervient après le calcul des probabilités.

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

docker compose run --rm spark /opt/spark/bin/spark-submit `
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
    docker compose run --rm spark /opt/spark/bin/spark-submit `
        --master 'local[2]' --driver-memory 1g `
        /opt/project/scripts/11_classification/train_classifier.py `
        --dataset FD001 --feature-tag w5_h30 --model $model --seed 42
    if ($LASTEXITCODE -ne 0) { throw "L'essai $model a échoué." }
}
```

Pour chaque modèle, vérifier que le journal affiche 80 moteurs d’apprentissage, 20 moteurs de validation et 4 289 prédictions. Comparer le F1, le rappel, les faux négatifs et la ROC AUC de la classe positive, ainsi que les temps d’exécution. Ces paramètres sont les points de départ pour une prochaine étape d’optimisation.

## Mesurer l’apport des variables temporelles sur FD001 à FD004

Les deux variantes lisent la même table Hive `cmapss_features.fd001_w5_h30_train_features` et utilisent la même cible `failure_risk` (RUL ≤ 30 cycles). L’option `--feature-set raw` sélectionne uniquement les 3 réglages opérationnels et les 21 capteurs. L’option `--feature-set temporal` ajoute les 147 variables temporelles et reste la valeur par défaut. Pour chaque modèle, la graine 42 et les hyperparamètres de référence sont identiques entre les variantes.

Depuis PowerShell, démarrer le métastore, puis lancer les huit essais dans le même conteneur. NumPy est installé dans un répertoire temporaire du conteneur.

```powershell
docker compose up -d --wait --wait-timeout 300 hive-metastore
if ($LASTEXITCODE -ne 0) { throw 'Le démarrage de Hive a échoué.' }

$job = 'python3 -m pip install --no-cache-dir --target /tmp/ml-deps numpy==1.26.4; export PYTHONPATH=/tmp/ml-deps:$PYTHONPATH; for model in logistic_regression decision_tree random_forest gbt; do for features in raw temporal; do /opt/spark/bin/spark-submit --master local[2] --driver-memory 1g /opt/project/scripts/11_classification/train_classifier.py --dataset FD001 --feature-tag w5_h30 --window 5 --model $model --feature-set $features --seed 42; done; done'
docker compose run --rm spark bash -ec $job
if ($LASTEXITCODE -ne 0) { throw 'Le comparatif FD001 a échoué.' }
```

Attendre huit lignes de fin d’essai. Vérifier que chaque mode `raw` affiche 24 entrées et que chaque mode `temporal` en affiche 171. Les huit essais doivent afficher les mêmes effectifs et la même empreinte pour chaque partition (`Training SHA-256` et `Validation SHA-256`). Chaque empreinte repose sur les triplets triés `(engine_id, cycle, failure_risk)`, ce qui contrôle l’identité des observations et de leurs étiquettes. Pour chaque modèle, comparer le F1, le rappel, les faux négatifs et les temps d’entraînement et de prédiction.

### Reproduire le comparatif sur FD002, FD003 et FD004

Avec Hive démarré et les trois tables `cmapss_features.fd00N_w5_h30_train_features` disponibles pour `N = 2, 3, 4`, lancer les jeux l’un après l’autre depuis PowerShell. Réutiliser la variable `$job` du bloc ci-dessus.

```powershell
foreach ($dataset in 'FD002', 'FD003', 'FD004') {
    $datasetJob = $job.Replace('--dataset FD001', "--dataset $dataset")
    docker compose run --rm spark bash -ec $datasetJob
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

$outputRoot = Join-Path (Get-Location).Path 'data'
$runName = "fd001-tuning-$(Get-Date -Format yyyyMMdd-HHmmss)"
$job = 'python3 -m pip install --no-cache-dir --target /tmp/ml-deps numpy==1.26.4; export PYTHONPATH=/tmp/ml-deps:$PYTHONPATH; /opt/spark/bin/spark-submit --master local[2] --driver-memory 1g /opt/project/scripts/11_classification/tune_classifiers.py --output-dir /opt/results/' + $runName
docker compose run --rm -v "${outputRoot}:/opt/results" spark bash -ec $job
if ($LASTEXITCODE -ne 0) { throw 'L’optimisation FD001 a échoué.' }
```

Le dossier `data/<nom-exécution>` doit contenir `trials.csv` avec 23 lignes et `comparison.csv` avec huit lignes, une référence et une sélection par modèle. Les CSV contiennent les paramètres, les empreintes des partitions, les durées, les cellules de la matrice de confusion et les métriques de validation. Chaque CSV est mis à jour par remplacement atomique au cours du traitement. En cas d’arrêt, les lignes déjà écrites restent consultables.

### Provenance de l’exécution initiale

L’exécution initiale utilise Spark 4.0.1 et un catalogue Hive local. La table d’entraînement a été reconstruite avec `build_train_targets` (horizon de 30 cycles) et `add_temporal_features` (fenêtre de 5 cycles). Le TXT source comporte 20 631 observations pour 100 moteurs. Son empreinte SHA-256 est `963b5e22825b34d8b21c69e1aeb4af3e647050eb672ee8834ba4b5d91d2de0f8`. [Copie publique du fichier d’entraînement FD001](https://github.com/edwardzjl/CMAPSSData/blob/ed40e40e38f95fcfb84a8f48972a3f22a46fbb1d/train_FD001.txt)

Les partitions obtenues contiennent 16 342 lignes pour 80 moteurs d’entraînement et 4 289 lignes pour 20 moteurs de validation. Leurs empreintes correspondent aux journaux du comparatif FD001. Les durées proviennent de cette exécution locale et dépendent de la machine. [Résultats détaillés](resultats-classification/fd001/trials.csv) · [Comparaison avant/après](resultats-classification/fd001/comparison.csv)

### Vérifier la parité avec la table Hive du projet

Le manifeste [FD001](resultats-classification/fd001/feature-parity.json) a été calculé à partir du Parquet de l’exécution initiale. Il contient une empreinte des clés triées et une empreinte pour chaque colonne d’entrée et pour `failure_risk`. Le script contrôle aussi l’ordre des variables, l’unicité des clés et les valeurs invalides. Les empreintes des variables portent sur les valeurs encodées en double précision, sans arrondi. Toute divergence bloque la comparaison et indique les colonnes concernées lorsque les clés correspondent.

Depuis le dépôt sur le poste qui héberge les tables Hive, copier le manifeste dans le dossier monté par Spark et exécuter le contrôle.

```powershell
Copy-Item .\docs\resultats-classification\fd001\feature-parity.json .\scripts\11_classification\fd001-feature-parity.json
docker compose up -d --wait --wait-timeout 300 hive-metastore
if ($LASTEXITCODE -ne 0) { throw 'Le démarrage de Hive a échoué.' }
docker compose run --rm spark /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1g `
    /opt/project/scripts/11_classification/check_feature_parity.py `
    /opt/project/scripts/11_classification/fd001-feature-parity.json
if ($LASTEXITCODE -ne 0) { throw 'Parité FD001 non confirmée.' }
```
