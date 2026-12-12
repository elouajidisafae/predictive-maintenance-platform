# Étape 10 — Feature engineering et construction des cibles

Le script et les contrôles de cette étape reprennent le travail de la branche `feature/feature-engineering`, commit `3da7bf6`.

Le [rapport original de la binôme](rapport_partie4_feature_engineering.docx) est conservé tel quel depuis `03e9f74`. Pour reproduire le pipeline intégré, suivre les commandes de ce guide. La version locale de `build_features.py` ajoute notamment des contrôles des clés et de l’écriture HDFS.

Ce document décrit la mise en place progressive du pipeline de Feature Engineering à partir des tables préparées `cmapss_prepared.<dataset>_train`, `cmapss_prepared.<dataset>_test` et `cmapss_prepared.<dataset>_rul` dans Hive.

## 10.1 — Identification des colonnes et vérification de l'ordre des cycles

Le script [build_features.py](../scripts/10_feature_engineering/build_features.py) fonctionne **exclusivement en lecture seule** pour cette sous-tâche (`--check-only`, actif par défaut ; aucune table de sortie ni feature n'est encore créée).

### Colonnes identifiées

* **Clés :** `engine_id`, `cycle` (et `dataset` en mode `--dataset ALL` afin de distinguer par exemple le moteur `1` de `FD001` du moteur `1` de `FD002`).
* **Réglages opérationnels (3) :** `operational_setting_1` à `operational_setting_3`.
* **Capteurs (21) :** `sensor_1` à `sensor_21`.
* **Table RUL :** `engine_id`, `rul` (plus `dataset` en mode `--dataset ALL`).

### Contrôles effectués

1. **Compatibilité des schémas :** présence des colonnes attendues dans `train`, `test` et `rul`. En mode `--dataset ALL`, la compatibilité des schémas entre `FD001`, `FD002`, `FD003` et `FD004` est vérifiée avant leur union.
2. **Unicité des clés :** aucun doublon sur `(engine_id, cycle)` (ou `(dataset, engine_id, cycle)`).
3. **Ordre et continuité des cycles :** pour chaque moteur, les cycles commencent à `1` et progressent strictement de `+1` (vérifié via une fenêtre `PARTITION BY ... ORDER BY cycle`).
4. **Contrôles et statistiques `rul` :** absence de valeurs `NULL` (`engine_id` ou `rul`), absence de doublons et de valeurs négatives, correspondance exacte des identifiants moteur entre `test` et `rul`, et affichage des statistiques descriptives (`min`, `moyenne`, `max`).
5. **Résumé détaillé :** affichage explicite de toutes les colonnes identifiées ainsi que des volumes, plages de cycles et longueurs de trajectoires (`min`, `moyenne`, `max`) pour `train` et `test`.

### Exécution sur Windows (PowerShell)

Depuis la racine du dépôt, avec `hive-metastore` et HDFS actifs et les tables `cmapss_prepared` déjà créées :

```powershell
docker compose up -d --wait --wait-timeout 300 hive-metastore
docker compose run --rm spark /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1g /opt/project/scripts/10_feature_engineering/build_features.py --dataset FD001 --check-only
```

(`--check-only` étant le comportement par défaut, il peut être omis.)

Pour vérifier un autre sous-ensemble (`FD002`, `FD003`, `FD004`) ou les quatre réunis (`ALL`) :

```powershell
docker compose run --rm spark /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1g /opt/project/scripts/10_feature_engineering/build_features.py --dataset ALL
```

### Résultat attendu (`FD001`)

* Affichage des colonnes identifiées (clés, 3 réglages opérationnels, 21 capteurs, référence `rul`).
* `FD001_train`: `20631` lignes, `100` moteurs, plage de cycles `[1..362]` — `0` doublon, `0` anomalie d'ordre/continuité.
* `FD001_test`: `13096` lignes, `100` moteurs, plage de cycles `[1..303]` — `0` doublon, `0` anomalie d'ordre/continuité.
* `FD001_rul`: `100` lignes, `100` moteurs, statistiques RUL (`min`, `avg`, `max`) — `0` valeur nulle, `0` doublon, `0` valeur négative, `0` écart entre `test` et `rul`.
* Message final : `FD001 input columns and cycle order check passed.` (code de sortie `0`).

## 10.2 — Construction des cibles (`rul` et `failure_risk`)

Le mode `--check-targets` étend la vérification (toujours en lecture seule, sans écriture Hive) en construisant et en contrôlant les deux cibles supervisées :

1. **Régression (`rul`) sur `train` :** pour chaque moteur (`PARTITION BY engine_id`, ou `(dataset, engine_id)` en mode `ALL`), `rul = max(cycle) - cycle`. Au dernier cycle de chaque moteur d'entraînement, `rul = 0`.
2. **Évaluation sur `test` :** sélection du **dernier cycle observé** pour chaque moteur de `test` (`cycle == max(cycle)`), puis jointure avec `<dataset>_rul` sur la clé moteur pour associer la `rul` réelle.
3. **Classification binaire (`failure_risk`) :** définie à partir d'un horizon paramétrable (`--horizon`, `30` cycles par défaut) : `failure_risk = 1` si `rul <= horizon`, sinon `0`. Le script affiche le nombre et le pourcentage de cas positifs (`1`) et négatifs (`0`) sur `train` et `test` pour documenter l'équilibre des classes dans le rapport.

### Exécution sur Windows (PowerShell)

```powershell
docker compose run --rm spark /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1g /opt/project/scripts/10_feature_engineering/build_features.py --dataset FD001 --check-targets --horizon 30
```

### Résultat attendu (`FD001`, `--horizon 30`)

* `FD001_train` : `20631` lignes conservées, exactement `100` lignes avec `rul = 0` (une par moteur), aucune valeur nulle ou négative.
* `FD001_test` : `100` lignes (dernier cycle de chacun des 100 moteurs), chacune associée à sa `rul` de référence et à `failure_risk`.
* Affichage du résumé `=== Target Summary (horizon=30 cycles) ===` et du message final : `FD001 target construction check passed.` (code de sortie `0`).

## 10.3 — Création des variables temporelles avec Spark SQL

Le mode `--check-features` ajoute le calcul des variables temporelles (toujours en lecture seule) à partir d'une fenêtre causale par moteur (`PARTITION BY engine_id ORDER BY cycle ROWS BETWEEN <window-1> PRECEDING AND CURRENT ROW`), paramétrable via `--window` (`5` par défaut, ex. `5`, `10`, `20`).

### Variables construites pour chacun des 21 capteurs (`sensor_1` à `sensor_21`)

* `<sensor>_roll_mean_<w>` : moyenne glissante sur les $w$ derniers cycles disponibles.
* `<sensor>_roll_min_<w>` : minimum glissant.
* `<sensor>_roll_max_<w>` : maximum glissant.
* `<sensor>_roll_std_<w>` : écart-type glissant (`stddev_samp`).
* `<sensor>_roll_range_<w>` : amplitude glissante (`max - min`).
* `<sensor>_roll_trend_<w>` : pente d'évolution linéaire du capteur sur la fenêtre (`covar_pop(sensor, cycle) / var_pop(cycle)`).
* `<sensor>_delta_1` : variation par rapport au cycle précédent (`sensor - lag(sensor, 1)`).

### Règles au début d'une trajectoire et sur `test`

* **Début de trajectoire (`cycle < w`) :** la fenêtre utilise uniquement les cycles disponibles depuis le cycle `1`. Au cycle `1`, `stddev_samp`, `roll_trend` (`var_pop(cycle) = 0`) et `lag(..., 1)` étant indéfinis, ils sont explicitement fixés à `0.0` (`roll_range` vaut également `0.0`) afin de garantir l'absence de valeurs nulles pour Spark ML.
* **Test numérique intégré (`check_rolling_range_trend_math`) :** vérifie sur la série `[10, 20, 90]` que `Range = [0, 10, 80]` et `Trend = [0, 10, 40]` pour une fenêtre de trois cycles ou plus. Avec deux cycles, les dernières valeurs attendues sont 70 et 70. Le Lag intervient dans le Delta.
* **Jeu de test (`test`) :** les fenêtres glissantes sont calculées sur **tout l'historique disponible** de chaque moteur **avant** de filtrer sur le dernier cycle observé et de joindre `<dataset>_rul`.

### Exécution sur Windows (PowerShell)

```powershell
docker compose run --rm spark /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1g /opt/project/scripts/10_feature_engineering/build_features.py --dataset FD001 --check-features --window 5 --horizon 30
```

### Résultat attendu (`FD001`, `--window 5`)

* `FD001_train_features` : `20631` lignes, `175` colonnes ($26$ colonnes préparées + $2$ cibles + $147$ variables temporelles), `0` valeur `NULL` / `NaN` / `Inf`.
* `FD001_test_features` : `100` lignes, `175` colonnes, `0` valeur `NULL` / `NaN` / `Inf`.
* Affichage d'un aperçu des 6 premiers cycles du moteur `1` (`sensor_2`, moyenne, écart-type, range, trend, delta, `rul`, `failure_risk`) et du message final : `FD001 temporal features check passed.`.

## 10.4 — Prévention des fuites de données

Le mode `--check-leakage` vérifie (toujours en lecture seule) les garanties anti-fuite avant toute utilisation par Spark ML :

1. **Séparation stricte des rôles de colonnes :**
   * **Identifiants (`ID`) :** `engine_id`, `cycle` (et `dataset` en mode `ALL`), exclus des variables d'entrée du modèle.
   * **Cibles :** `rul` et `failure_risk`, séparées des variables d'entrée du modèle.
   * **Variables d'entrée ML (`171`) :** les 3 réglages opérationnels, les 21 capteurs bruts et les 147 variables temporelles. La colonne auxiliaire `last_cycle` utilisée pour calculer `rul` est absente des tables finales.
2. **Découpage reproductible par moteur (80/20, `seed=42`) :** `split_train_val_by_engine` répartit les moteurs de `train` entre apprentissage (`80%`) et validation (`20%`) de façon déterministe (`seed=42`). Toutes les lignes d'un même moteur restent dans le même groupe (`0` moteur en commun).
3. **Capteurs constants calculés sur `train` uniquement :** le diagnostic identifie les capteurs bruts (parmi `sensor_1` à `sensor_21`) à variance nulle sur les moteurs d’apprentissage issus du découpage 80/20 et sans les supprimer automatiquement. Toute normalisation ou sélection ultérieure devra également être ajustée uniquement sur les moteurs d'entraînement.

### Exécution sur Windows (PowerShell)

```powershell
docker compose run --rm spark /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1g /opt/project/scripts/10_feature_engineering/build_features.py --dataset FD001 --check-leakage --window 5 --horizon 30
```

### Résultat attendu (`FD001`)

* `=== Data Leakage Checks ===` : `2` (ou `3` en mode `ALL`) colonnes d'identifiants, `2` colonnes cibles, `171` colonnes d'entrée ML.
* Découpage 80/20 (`seed=42`) : `80` moteurs en `train`, `20` moteurs en `val`, `overlap=0 engines`.
* Liste des capteurs bruts constants sur les moteurs d’apprentissage (conservés dans les données).
* Message final : `FD001 anti-leakage check passed.` (code de sortie `0`).

## 10.5 — Enregistrement, vérification et reproduction (`cmapss_features`)

Le mode `--write-features` enchaîne l'ensemble des contrôles (10.1 à 10.4), vérifie les droits d'écriture HDFS, puis enregistre les deux tables Parquet dans une base Hive dédiée (`cmapss_features`) sans jamais modifier ni écraser `cmapss_raw` ou `cmapss_prepared`.

### Sorties produites pour un sous-ensemble `<dataset>`

* `cmapss_features.<prefix>_train_features` → `hdfs://namenode:8020/data/features/cmapss/<prefix>/<prefix>_train_features`
* `cmapss_features.<prefix>_test_features` → `hdfs://namenode:8020/data/features/cmapss/<prefix>/<prefix>_test_features`

### Contrôler les sorties existantes avant toute écriture

Pour les pipelines intégrés, le préfixe est le nom du jeu en minuscules suivi de `_w5_h30`. Les versions sans suffixe peuvent coexister. Le contrôle suivant consulte le catalogue et les répertoires existants.

```powershell
docker compose exec -T hive-server beeline -u jdbc:hive2://localhost:10000/default -n hive -e "SHOW TABLES IN cmapss_features; DESCRIBE cmapss_features.fd001_w5_h30_train_features;"
docker compose exec -T namenode hdfs dfs -ls /data/features/cmapss
```

Repérer les quatre paires de tables avec suffixe. Les 175 colonnes par jeu correspondent à 171 entrées (3 réglages, 21 capteurs, 147 variables temporelles), deux clés et deux cibles. Les contrôles de structure ne suffisent pas à prouver que les valeurs correspondent aux entraînements historiques. Pour FD001, voir le [contrôle des empreintes](11_classification.md). Pour les quatre jeux, voir la [vérification des entrées de régression](12_integration_regression.md).

### Création sur une installation neuve

Le tag `w5_h30` associe une fenêtre de cinq cycles à un horizon de trente cycles. Il évite le conflit avec les anciennes tables à 133 colonnes. Un schéma incompatible arrête le script. À schéma compatible, l’écriture utilise `overwrite`. Le bloc ci-dessous refuse donc de réutiliser un répertoire déjà présent. En cas d’arrêt partiel, inspecter le catalogue et HDFS avant de reprendre uniquement les jeux absents.

```powershell
docker compose up -d --wait --wait-timeout 300 hive-metastore
if ($LASTEXITCODE -ne 0) { throw 'Metastore indisponible' }
docker compose exec -T namenode timeout 75 hdfs dfsadmin -safemode wait
if ($LASTEXITCODE -ne 0) { throw 'HDFS indisponible en écriture' }
foreach ($ds in 'FD001','FD002','FD003','FD004') {
    $dir = "/data/features/cmapss/$($ds.ToLowerInvariant())_w5_h30"
    docker compose exec -T namenode hdfs dfs -mkdir -p /data/features/cmapss
    if ($LASTEXITCODE -ne 0) { throw 'Répertoire parent inaccessible' }
    docker compose exec -T namenode hdfs dfs -mkdir $dir
    if ($LASTEXITCODE -ne 0) { throw "Création refusée ou chemin existant $dir" }
    docker compose exec -T namenode hdfs dfs -chown spark $dir
    if ($LASTEXITCODE -ne 0) { throw "Droits HDFS à vérifier pour $dir" }
    docker compose run --rm spark /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1g /opt/project/scripts/10_feature_engineering/build_features.py --dataset $ds --window 5 --horizon 30 --write-features --output-tag w5_h30
    if ($LASTEXITCODE -ne 0) { throw "Échec du traitement $ds" }
}
```

### Relecture et passage au ML

Pour FD001, le contrôle attend 20 631 cycles d’entraînement dont 100 fins de trajectoire à RUL nulle, 100 moteurs de test distincts et aucune valeur manquante ou non finie. Le message final attendu est `FD001 feature tables validation passed.`. Les 104 897 cycles de test des quatre jeux servent à construire les historiques. Seule la dernière observation par moteur est retenue pour les 707 évaluations NASA. La répartition par jeu suit le [contrat commun](11_contrat_resultats_ml.md).

| Jeu | Lignes d’entraînement attendues | Lignes de test attendues |
|---|---:|---:|
| FD001 | 20 631 | 100 |
| FD002 | 53 759 | 259 |
| FD003 | 24 720 | 100 |
| FD004 | 61 249 | 248 |

Pour la première campagne, valider les quatre jeux séparément. `ALL` reste disponible pour une expérience qui réunit les jeux. Les sorties ont alors 176 colonnes et les clés moteur incluent le jeu.
