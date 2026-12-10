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
