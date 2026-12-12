# Intégration locale de la régression

## Lire la campagne historique avant toute reproduction

La [documentation de la binôme](12_ml_regression.md) et les [neuf journaux UTF-16](../data/regression/lot1_v1/logs/) conservent le protocole d’origine. Pour restaurer les résultats, suivre les étapes 1 à 3 puis 5. L’étape 4 sert à disposer des artefacts Spark pour l’inférence. Elle n’est pas requise pour importer les résultats historiques.

### Des essais aux cinq configurations

1. **Référence** — [train_regression.py](../scripts/12_ml_regression/train_regression.py) sépare les moteurs avec la graine 42. A entraîne un modèle par jeu. B réunit les jeux et garde le couple jeu-moteur comme clé. Une trajectoire reste dans une seule partition.
2. **Optimisation** — [tune_regression.py](../scripts/12_ml_regression/tune_regression.py) compare 20 configurations par ensemble d’apprentissage sur la RMSE de validation, en cycles. Une erreur élevée pèse davantage dans ce critère. Les résultats de test sont rapportés séparément. Les 32 lignes de `model_tuning.csv` résument les comparaisons par modèle et jeu de test. Elles ne permettent pas de reconstruire le score de chaque candidat.
3. **Évaluation** — [evaluate_regression.py](../scripts/12_ml_regression/evaluate_regression.py) compare 24 entrées brutes et 171 entrées enrichies sur les mêmes partitions. Les journaux A et B indiquent le mode `tune`. Les deux variantes sont optimisées. Il faut donc distinguer cette comparaison de celle entre paramètres initiaux et optimisés.

| Algorithme | Grille extraite du script | Candidats |
|---|---|---:|
| Régression linéaire | `regParam` 0,01 / 0,1 / 1 × `elasticNetParam` 0 / 0,5 | 6 |
| Arbre | Profondeur 4 / 6 / 8 × minimum 5 / 10 observations par nœud | 6 |
| Forêt aléatoire | 30 / 50 arbres × profondeur 6 / 10 | 4 |
| GBT | Triplets (itérations, profondeur, pas) de (30, 3, 0.1), (30, 5, 0.05), (50, 3, 0.05), (50, 4, 0.1) | 4 |

Le `VectorAssembler` respecte l’ordre des entrées. La régression linéaire applique aussi un centrage et une réduction ajustés uniquement sur l’entraînement. Les modèles à arbres reçoivent le vecteur assemblé. Les contrôles FD001 des journaux `fd001_*` ne constituent pas un cinquième jeu de données.

### Validation et effet des variables temporelles

Les deux colonnes de droite donnent la meilleure RMSE de validation de chaque variante. La colonne « initiale » donne la référence du même algorithme que le gagnant enrichi avant réglage. Les quatre lignes B du CSV réutilisent un seul score global de validation.

| Entraînement | Gagnant enrichi et paramètres | Initiale | 24 entrées optimisées | 171 entrées optimisées |
|---|---|---:|---:|---:|
| A FD001 | Forêt, profondeur 10, 30 arbres | 45,00 | 44,91 | 44,37 |
| A FD002 | Forêt, profondeur 10, 50 arbres | 49,81 | 47,23 | 47,25 |
| A FD003 | Linéaire, regParam 1, elasticNetParam 0,5 | 70,77 | 69,99 | 69,25 |
| A FD004 | Forêt, profondeur 10, 50 arbres | 60,58 | 55,55 | 56,10 |
| B global | Forêt, profondeur 10, 30 arbres | 59,91 | 55,85 | 55,52 |

Les cinq configurations du [JSON de transfert](../data/regression/lot1_v1/winning_models_summary.json) sont les gagnantes **avec variables temporelles**. Les meilleurs scores à 24 entrées sont tous obtenus par une forêt. Sur FD003, l’algorithme change entre les variantes. Sur FD002 et FD004, les 24 entrées donnent une RMSE de validation légèrement inférieure. La sauvegarde respecte le choix transmis et conserve ces limites.

### Test NASA historique

Les 64 lignes de métriques couvrent deux approches, deux variantes, quatre familles et quatre jeux de test. Les prédictions individuelles couvrent uniquement les gagnants enrichis. Voici les RMSE du test en cycles, avec chaque gagnant sélectionné sur validation dans sa variante.

| Jeu | A sans variables temporelles | A avec | B sans variables temporelles | B avec |
|---|---:|---:|---:|---:|
| FD001 | 31,59 | 32,91 | 30,25 | 33,15 |
| FD002 | 30,64 | 31,00 | 31,26 | 31,42 |
| FD003 | 51,94 | 55,98 | 47,30 | 48,29 |
| FD004 | 43,08 | 43,34 | 39,64 | 38,34 |

À 171 entrées, A obtient une RMSE plus faible sur FD001 et FD002, B sur FD003 et FD004. Sur FD003 les deux R² sont négatifs (−0,828 et −0,361). Les deux modèles y font moins bien en erreur quadratique qu’une prédiction constante égale à la moyenne des RUL de ce test. Ces constats ne changent pas la sélection. Les 64 triplets RMSE de validation, RMSE de test et MAE de test concordent avec les journaux A/B. Les huit RMSE enrichies ont aussi été recalculées à partir des 1 414 prédictions archivées et concordent à l’arrondi publié.

```powershell
$lot = 'data/regression/lot1_v1'
Get-ChildItem "$lot/logs" -Filter '*.log' | ForEach-Object {
    $_.Name
    Get-Content -LiteralPath $_.FullName -Encoding Unicode -Tail 1
}
Import-Csv "$lot/model_metrics.csv" | Where-Object is_best_val -eq 't' |
    Sort-Object test_dataset,approach,feature_set |
    Format-Table test_dataset,approach,feature_set,model,val_rmse,test_rmse,test_mae,test_r2
Import-Csv "$lot/model_tuning.csv" | Where-Object is_selected -eq 't' |
    Format-Table approach,train_dataset,test_dataset,model,base_val_rmse,tuned_val_rmse
```

## Étape 1 — transfert historique du 12 décembre 2026

Les 21 fichiers proviennent de `regression_transfer.zip`, empreinte SHA-256 `DC21C84EC913A29ED32AEA074F5C123DB7E610FC7F637443D4CFE7F1C09DFC80`. Les copies ont été comparées octet par octet à l’archive. Les cinq scripts, les neuf journaux UTF-16 et la documentation correspondent aussi au commit `03e9f7466b8a5fb92f018758a8b5a9f00ec823d6` de la branche source.

| Dans le ZIP sous `regression_transfer/` | Destination |
|---|---|
| `scripts/` | [Scripts originaux](../scripts/12_ml_regression/) |
| `docs/12_ml_regression.md` | [Documentation originale](12_ml_regression.md) |
| `logs/` | [Journaux](../data/regression/lot1_v1/logs/) |
| `csv/`, `README.md`, `winning_models_summary.json` | [Lot historique](../data/regression/lot1_v1/) |

Le README original décrit les chemins du ZIP. Les commandes originales supposent l’environnement de l’autrice. Ne pas exécuter les scripts de stockage pour importer les CSV tels quels. Le script Hive réentraîne des modèles et les schémas diffèrent du contrat local.

Contrôle depuis la racine du projet sous PowerShell, sans exécuter les scripts reçus.

```powershell
git branch --show-current
if (Test-Path "$HOME/Downloads/regression_transfer.zip") {
    Get-FileHash "$HOME/Downloads/regression_transfer.zip" -Algorithm SHA256
}
Get-Content data/SHA256SUMS | Where-Object { $_ -match '  (data/regression/lot1_v1/|scripts/12_ml_regression/|docs/12_ml_regression\.md$)' } | Measure-Object
Get-ChildItem data/regression/lot1_v1/*.csv | ForEach-Object {
    [PSCustomObject]@{ Fichier = $_.Name; Lignes = (Import-Csv $_.FullName).Count }
}
```

Le lot `lot1_v1` contient 64 métriques, 1 414 prédictions, 64 mesures de performance et 32 synthèses d’optimisation. Le JSON conserve les configurations des cinq gagnants. Aucun modèle entraîné ne figure dans le transfert.

Avant tout réentraînement, contrôler la définition, l’ordre et les valeurs des 171 variables, les clés et les partitions par moteur des approches A et B. La concordance des cycles et RUL du test ne prouve pas celle des variables. Si les empreintes sources manquent, documenter la limite et demander les références nécessaires. Garder les futurs artefacts, prédictions et chronométrages sous un identifiant distinct de `lot1_v1`.

## Étape 2 — compatibilité vérifiée le 12 décembre 2026

### Contrôle des entrées sans entraînement

```powershell
$data = (Resolve-Path .\data).Path
docker compose run --rm --no-deps -v "${data}:/opt/results:ro" spark `
    /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 2g `
    /opt/project/scripts/12_ml_regression/check_regression_inputs.py
```

[Contrôle Spark](../scripts/12_ml_regression/check_regression_inputs.py) exécuté avec Spark 4.0.1 et NumPy 1.26.4. Les cinq pipelines d’origine ont pu être construits sans ajustement ni installation de dépendance. La lecture utilise les huit tables `cmapss_features.fd00N_w5_h30_{train,test}_features`. Les noms et l’ordre des 171 entrées concordent. Les quatre empreintes d’apprentissage correspondent aux archives locales de classification. La RUL d’apprentissage égale le dernier cycle moins le cycle courant. Les 707 triplets moteur, cycle et RUL du test correspondent aux deux approches dans les CSV reçus.

La séparation d’origine (graine 42) reproduit les effectifs des journaux sans moteur partagé. A utilise 80/20, 208/52, 80/20 et 199/50 moteurs par jeu. B sépare après union avec la clé (dataset, engine_id), soit 567/142 moteurs et 127 365/32 994 cycles. Ne pas reprendre les partitions globales de classification. Le transfert ne contient ni empreintes des valeurs de la binôme ni listes de moteurs par partition. La parité exacte entre postes ne peut donc pas être prouvée. Le contrôle préalable local et la comparaison des prédictions après rechargement sont complémentaires.

### Schémas et provenance

Pour une installation neuve utiliser les deux fichiers `create_*_tables.sql` de [scripts/ml/sql](../scripts/ml/sql/). Sur le poste existant les migrations suivantes ont déjà été appliquées aux quatre tables de régression vides. Ne pas rejouer la migration Hive. En cas de reprise partielle vérifier chaque table avant tout ajout.

```powershell
Get-Content -Raw .\scripts\ml\migrations\migrate_regression_hive.sql | docker compose exec -T hive-server beeline -u jdbc:hive2://localhost:10000/default -n hive --silent=true -f /dev/stdin
if ($LASTEXITCODE -ne 0) { throw 'Erreur Hive' }
Get-Content -Raw .\scripts\ml\migrations\migrate_regression_postgres.sql | docker compose exec -T postgres psql -X -U maintenance_admin -d predictive_maintenance -f -
if ($LASTEXITCODE -ne 0) { throw 'Erreur PostgreSQL' }
```

Contrôles après migration — 20 colonnes métriques, 17 prédictions, 17 benchmarks et 23 tuning dans les deux moteurs. À cette étape les tables de régression étaient encore vides. Les 8 métriques et 1 414 prédictions de classification PostgreSQL sont préservées.

Pour reproduire cet import, garder `run_id=lot1_v1` et construire `experiment_id` avec le lot, l’approche, la variante de variables, les jeux train/test et le modèle. `dataset` désigne le jeu de test. Conserver le timestamp UTC du lot comme date de publication, pas comme heure de chaque ajustement. Mapper `test_rmse/test_mae/test_r2` vers `rmse/mae/r2` et conserver la RMSE de validation à part. Associer les durées par clé aux métriques. Les benchmarks gardent la somme des temps de prédiction et les deux composantes. Ne compter le temps d’entraînement global qu’une fois par modèle et variante. Pour le tuning, `metric_value` conserve la RMSE de validation optimisée et `is_best` reprend `is_selected`. Les 24 paramètres absents restent NULL. Les 32 lignes sont des synthèses. Réserver un nouveau lot aux futurs modèles réentraînés.

Incident local — connexion Beeline fermée avant migration, HiveServer2 signalait `GC overhead limit exceeded`. Après `docker compose restart --no-deps hive-server`, le contrôle SHOW TABLES et les migrations ont réussi. Le service est revenu à healthy. Aucune modification de configuration mémoire.

```powershell
docker compose ps hive-server
docker compose exec -T hive-server beeline -u jdbc:hive2://localhost:10000/default -n hive -e "DESCRIBE cmapss_ml_regression.model_metrics;"
docker compose exec -T postgres psql -X -U maintenance_admin -d predictive_maintenance -c "SELECT table_name,count(*) FROM information_schema.columns WHERE table_schema='public' AND table_name LIKE 'regression_%' GROUP BY 1 ORDER BY 1;"
```

## Étape 3 — publication historique dans Hive, 12 décembre 2026

[Script indépendant](../scripts/12_ml_regression/publish_regression_archives.py) pour le seul lot `lot1_v1`. Depuis la racine, vérifier en lecture seule avec la commande suivante. Pour la publication initiale uniquement, retirer `--verify-only`.

```powershell
$lot = (Resolve-Path .\data\regression\lot1_v1).Path
docker compose run --rm --no-deps -e HADOOP_USER_NAME=hive -e TZ=UTC -v "${lot}:/opt/lot:ro" spark `
    /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1g `
    /opt/project/scripts/12_ml_regression/publish_regression_archives.py --source /opt/lot --verify-only
```

Premier passage dans `cmapss_ml_regression` — 64 lignes dans `model_benchmarks`, 64 dans `model_metrics`, 1 414 dans `model_predictions` et 32 dans `model_tuning`. Deuxième passage en mode publication — 1 574 lignes vérifiées, zéro ajout. Les 24 valeurs manquantes de `params_json` restent NULL.

Les empreintes SHA-256 portent sur les octets des quatre fichiers originaux, fins de ligne comprises. Les identifiants suivent l’ordre lot, approche, variante, jeu d’apprentissage, jeu de test et modèle. Le libellé `tuning-summary` identifie une synthèse par expérience. Le champ `prediction_time_sec` reprend le temps total validation et test. Les effectifs d’apprentissage viennent des journaux et les effectifs de prédiction désignent les moteurs de test. Les cinq ajustements de sauvegarde utilisent l’identifiant distinct `regression-save-20261212`.

Spark compare toutes les colonnes après conversion des CSV au schéma Hive, en tenant compte des répétitions. Les quatre tables sont contrôlées avant insertion. L’ajout se fait table par table, sans transaction commune. Exécuter une seule publication à la fois. Un lot partiel dans une table ou un écart bloque la relance. Les tables complètes et identiques sont ignorées.

## Étape 4 — sauvegarde des cinq gagnants, 12 décembre 2026

[Script de sauvegarde](../scripts/12_ml_regression/save_final_regression_models.py) exécuté avec Spark 4.0.1, deux threads et 2 Go pour le pilote. Les paramètres proviennent de `winning_models_summary.json`. Les pipelines d’origine sont construits par `build_tuned_pipeline` après vérification des entrées. Les quatre modèles A utilisent les partitions spécialisées. Le modèle B utilise les 127 365 cycles du split global après union. Les données réservées à la validation ne servent pas à l’ajustement. Aucun réglage sur le test.

Chemin HDFS — `/data/models/regression/w5_h30/regression-save-20261212/{fd001,fd002,fd003,fd004,global}/`. Chaque dossier contient :

- `model/` — PipelineModel Spark avec VectorAssembler, StandardScalerModel pour FD003 et prédicteur.
- `manifest.json` — lot, configuration gagnante, découpage, ordre des 171 variables, tables, empreintes locales, date UTC, durée et empreinte des prédictions avant rechargement.
- `verification.json` — comparaison des prédictions rechargées au CSV historique par jeu, RMSE, MAE, MSE, R², NASA Score et temps de prédiction.

Contrôle en lecture seule depuis la racine. Pour l'exécution initiale uniquement, le dossier parent a été créé avec les commandes ci-dessous et le script a été lancé sans `--verify-only`. En cas de manifeste absent avec un modèle déjà présent, le script refuse l’écrasement.

```powershell
$data = (Resolve-Path .\data).Path
docker compose run --rm --no-deps -e HADOOP_USER_NAME=hive -e TZ=UTC -v "${data}:/opt/results:ro" spark `
    /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 2g `
    /opt/project/scripts/12_ml_regression/save_final_regression_models.py --verify-only
```

Préparation initiale du chemin HDFS, déjà effectuée :

```powershell
docker compose exec -T namenode hdfs dfs -mkdir -p /data/models/regression/w5_h30
if ($LASTEXITCODE -ne 0) { throw 'HDFS mkdir' }
docker compose exec -T namenode hdfs dfs -chown hive /data/models/regression/w5_h30
```

Les signatures SHA-256 portent sur les tuples triés jeu, moteur, cycle, RUL réelle et prédiction. La signature doit être identique avant et après rechargement. La comparaison avec le poste d’origine utilise séparément les prédictions de `lot1_v1` et compte les écarts absolus supérieurs à 10⁻⁸ cycle. L’absence d’empreintes sources des variables de la binôme reste une limite. Les temps de prédiction incluent la matérialisation sur le test après rechargement. Aucun temps de prédiction sur validation n’est imputé.

| Modèle | Ajustement (s) | Prédiction (s) | RMSE test en cycles |
|---|---:|---:|---|
| A FD001 | 30,887 | 0,672 | 32,9126 |
| A FD002 | 63,470 | 1,271 | 30,9991 |
| A FD003 | 13,384 | 0,553 | 55,9759 |
| A FD004 | 80,722 | 0,684 | 43,3436 |
| B global | 96,527 | 1,845 | FD001 à FD004 — 33,1531 / 31,4232 / 48,2884 / 38,3363 |

Les quatre forêts reproduisent exactement les prédictions historiques. Pour la régression linéaire FD003, l’écart maximal est de 9,28 × 10⁻¹² cycle. Les cinq signatures avant et après sauvegarde concordent. Spark a relu et validé les cinq lignes ajoutées dans `cmapss_ml_regression.model_benchmarks` sous `regression-save-20261212`. L’export historique doit filtrer sur `run_id = 'lot1_v1'` pour exclure ces nouveaux temps.

## Étape 5 — export PostgreSQL du 12 décembre 2026

[Export JDBC](../scripts/12_ml_regression/export_regression_to_postgres.py) depuis la racine du dépôt. La commande suivante vérifie les résultats en lecture seule. Pour publier les lignes manquantes, retirer `--verify-only`.

```powershell
$lot = (Resolve-Path .\data\regression\lot1_v1).Path
docker compose run --rm --no-deps -e POSTGRES_PASSWORD -e TZ=UTC -v "${lot}:/opt/lot:ro" spark `
    /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1g `
    --driver-class-path /opt/spark/hive-client/postgresql-42.7.8.jar `
    /opt/project/scripts/12_ml_regression/export_regression_to_postgres.py --source /opt/lot --verify-only
```

Le pilote Spark compare les lignes du lot historique `lot1_v1` aux CSV convertis au schéma Hive. Les deux tables sont ensuite contrôlées et complétées dans une transaction JDBC unique. Toute divergence provoque une annulation. La première exécution a inséré 64 métriques et 1 414 prédictions. La seconde a vérifié toutes les colonnes avec zéro ajout. Ce premier export exclut les benchmarks et le tuning. L’[export de visualisation](11_contrat_resultats_ml.md) transfère ensuite 69 chronométrages et 32 synthèses. Les empreintes des deux tables de classification sont restées identiques.

```powershell
@'
SELECT run_id, approach, count(*) AS metrics, count(DISTINCT experiment_id) AS ids
FROM regression_metrics GROUP BY 1,2 ORDER BY 1,2;
SELECT p.run_id, p.approach, count(*) AS predictions,
       count(DISTINCT (p.dataset,p.engine_id,p.cycle)) AS unique_keys,
       count(*) FILTER (WHERE m.experiment_id IS NULL) AS orphans
FROM regression_predictions p LEFT JOIN regression_metrics m USING (experiment_id)
GROUP BY 1,2 ORDER BY 1,2;
'@ | docker compose exec -T postgres psql -X -U maintenance_admin -d predictive_maintenance
```

Résultats par approche A et B — 32 identifiants de métriques distincts, 707 prédictions uniques et zéro prédiction orpheline. Les métriques couvrent toutes les variantes. Les prédictions portent uniquement sur les gagnants avec variables temporelles. Utiliser `experiment_id` pour relier ces deux tables.
