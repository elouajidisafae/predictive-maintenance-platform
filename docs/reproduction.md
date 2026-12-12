# Reproduire le projet sur un autre ordinateur

Choisir le parcours avant de démarrer. Les commandes utilisent PowerShell sous Windows depuis la racine du dépôt, sauf la commande de clonage.

| Objectif | Sections | Besoin supplémentaire |
|---|---|---|
| Consulter les résultats locaux | 1 | Aucun service Docker |
| Restaurer les résultats historiques dans Hive puis PostgreSQL | 1, 2, 4 et 5 | Archives et images Docker |
| Reconstituer les données et les variables | 1 à 3 | Les douze TXT NASA |
| Disposer aussi des modèles | 1 à 6 | Sauvegarde HDFS cohérente ou ajustements finaux autorisés |
| Présenter un poste déjà alimenté | [Démonstration](demonstration.md) | Services actifs |

## 1. Obtenir une copie complète

Depuis un répertoire parent sans copie existante, cloner la branche intégrant les archives. Le commit historique `2f5aadb` précède la restructuration. Vérifier la présence du manifeste avant de poursuivre. Utiliser Git pour Windows et respecter les règles de `.gitattributes` afin de conserver les octets des CSV et des journaux UTF-16.

```powershell
git clone --branch feature/setup-environnement --single-branch https://github.com/elouajidisafae/predictive-maintenance-platform.git
Set-Location .\predictive-maintenance-platform
git log -1 --oneline
```

Après clonage ou transfert manuel d’une copie complète, vérifier les prérequis et les archives. Une copie de fichiers sans `.git` permet d’exécuter le projet, mais les commandes Git nécessitent un dépôt.

```powershell
Get-Item compose.yaml, scripts/ml/sql/create_hive_tables.sql, scripts/ml/sql/create_postgres_tables.sql, scripts/11_classification/export_classification_to_postgres.py, scripts/12_ml_regression/publish_regression_archives.py, scripts/12_ml_regression/export_regression_to_postgres.py -ErrorAction Stop
$liste = Get-Content -LiteralPath data/SHA256SUMS -ErrorAction Stop
if ($liste.Count -ne 69) { throw 'Manifeste incomplet pour cette version' }
foreach ($ligne in $liste) {
    $hash, $chemin = $ligne -split '  ', 2
    if ((Get-FileHash -LiteralPath $chemin -Algorithm SHA256 -ErrorAction Stop).Hash -ne $hash) {
        throw "Archive différente : $chemin"
    }
}
"Archives vérifiées : $($liste.Count)"
```

En cas d’écart, comparer les fins de ligne et recopier le fichier de référence. Ne pas recalculer le manifeste pour masquer une divergence. Les [archives](../data/README.md) ne contiennent ni les blocs HDFS ni le metastore ni les bases PostgreSQL.

## 2. Démarrer une infrastructure neuve

Installer les [prérequis Windows](02_environnement.md). Les premières constructions téléchargent des images et des dépendances. Le poste de référence disposait de quatre processeurs logiques et d’environ 13,7 Gio accessibles à Docker. Cette observation ne fixe pas un minimum.

Sur un poste déjà configuré, préserver le secret associé au volume PostgreSQL. Sur une installation neuve, le bloc crée un secret local uniquement si le fichier manque. Une copie vide de `.env.example` ne suffit pas. Si une variable de session `POSTGRES_PASSWORD` existe, vérifier qu’elle correspond au secret prévu avant de continuer.

```powershell
if (-not (Test-Path -LiteralPath .env)) {
    "POSTGRES_PASSWORD=$([guid]::NewGuid().ToString('N'))" | Set-Content -LiteralPath .env -Encoding ascii
}
docker compose --profile "*" config --quiet
if ($LASTEXITCODE -ne 0) { throw 'Configuration Compose invalide' }
docker compose up -d --build --wait --wait-timeout 300 hive-server
if ($LASTEXITCODE -ne 0) { throw 'Vérifier les services Hive, HDFS et PostgreSQL' }
docker compose build spark
if ($LASTEXITCODE -ne 0) { throw 'Construction Spark interrompue' }
docker compose ps postgres namenode datanode hive-metastore hive-server
docker compose exec -T namenode timeout 75 hdfs dfsadmin -safemode wait
docker compose exec -T hive-server beeline -u jdbc:hive2://localhost:10000/default -n hive -e "SHOW DATABASES;"
```

Attendre les cinq services opérationnels et la sortie du mode sécurisé HDFS. En cas d’échec, consulter `docker compose logs --tail 60 hive-server hive-metastore`. Les [tests d’infrastructure](03_infrastructure.md) détaillent les dépendances. HBase et ZooKeeper servent aux benchmarks d’accès et à l’historique moteur. Après les exports des huit historiques, suivre les [étapes 7C et 7D](visualisation.md#7c--accès-ciblé-aux-historiques) pour charger HBase et tester le lot Spark. Le démarrage de Spark sans argument utilise une table de contrôle créée par le test Hive du guide d’infrastructure.

## 3. Reconstituer les tables NASA si nécessaire

Sur une installation neuve, placer `train_FD001.txt`, `test_FD001.txt` et `RUL_FD001.txt` ainsi que leurs équivalents FD002 à FD004 directement dans `data/raw`. Ces fichiers sont à récupérer séparément auprès du groupe ou dans le jeu NASA C-MAPSS. Les CSV ML ne permettent pas de reconstituer les séries de capteurs.

Exécuter les blocs des guides dans cet ordre. Après tout échec, arrêter le parcours et vérifier la sortie du dernier script. Les commandes d’ingestion et de préparation peuvent remplacer des fichiers existants.

| Ordre | Commandes à suivre | Critère de passage |
|---|---|---|
| 1 | [Exploration](04_exploration.md), boucle de validation des quatre jeux | 160 359 cycles train, 104 897 cycles test, 707 RUL |
| 2 | [Ingestion](05_ingestion.md), conversion, transfert, enregistrement Hive puis contrôle Spark pour chaque jeu | 12 tables brutes, trois par jeu |
| 3 | [Préparation](06_preparation.md), diagnostic puis écriture Parquet | 12 tables préparées, égalité des lignes brutes et préparées |
| 4 | [Feature Engineering](10_feature_engineering.md), section 10.5 « Création sur une installation neuve » | 8 tables avec suffixe de configuration `w5_h30`, 175 colonnes par table |
| 5 | [Contrôle des entrées](12_integration_regression.md), étape 2, bloc de contrôle Spark uniquement | 171 variables explicatives, clés et partitions validées |

Ne pas exécuter les campagnes des étapes 07 et 09 pour restaurer le projet. Les [12 CSV de benchmarks](resultats-benchmarks/README.md) sont directement consultables.

## 4. Restaurer les résultats historiques sans entraînement

Utiliser les commandes des sections indiquées, dans l’ordre. Sur une base neuve, ignorer les migrations. Une table déjà renseignée mais différente impose d’examiner les identifiants et la provenance avant toute reprise.

1. **Schémas** — dans le [contrat ML](11_contrat_resultats_ml.md), exécuter « Créer les tables sur Windows ». Vérifier les quatre tables de chaque base Hive et les huit tables de `predictive_maintenance`.
2. **Classification** — dans le [guide classification](11_classification.md), exécuter « Publier l’évaluation finale dans Hive », y compris « Restaurer le second comparatif », puis « Publier les archives de validation dans Hive ». Sauter les sections d’entraînement. Les deux comparatifs ont des identifiants différents. Attendre 16 métriques, 2 828 prédictions, 412 lignes de réglage et 108 chronométrages.
3. **Régression** — dans le [guide d’intégration](12_integration_regression.md), utiliser l’étape 3 avec `publish_regression_archives.py`. Retirer `--verify-only` pour le premier import, puis le conserver pour vérifier. Attendre 64 métriques, 1 414 prédictions, 32 synthèses et 64 chronométrages. Les scripts originaux de stockage de la binôme appartiennent au protocole historique.
4. **Export JDBC** — exécuter « Export historique vers PostgreSQL » du contrat ML, puis l’étape 5 du guide de régression avec `export_regression_to_postgres.py`. Retirer `--verify-only` pour ce premier export de régression, puis le remettre pour contrôler. Respecter le chemin du pilote JDBC et le montage du lot indiqués dans chaque bloc. La classification exporte uniquement `nasa-test-global-gbt-20261212`.

5. **Réglages et durées** — suivre la section « Visualisation, étape 2 » du [contrat ML](11_contrat_resultats_ml.md). Après une restauration ultérieure des chronométrages dans Hive, relancer uniquement cet export pour les intégrer.

## 5. Contrôler la restitution

Exécuter le bloc « Rapprochement PostgreSQL en lecture seule » du [contrat commun](11_contrat_resultats_ml.md). Il vérifie les deux approches sur les clés jeu, moteur et cycle. Résultats historiques attendus :

| Tâche | Métriques | Prédictions | Chronométrages et réglages PostgreSQL |
|---|---:|---:|---:|
| Classification | 8 | 1 414 | 108 (+5 si sauvegardes) et 412 |
| Régression | 64 | 1 414 | 64 (+5 si sauvegardes) et 32 |

Chaque approche couvre 707 moteurs, avec zéro anomalie entre la cible de classification et `rul_actual <= 30`. Les deux approches portent sur les mêmes moteurs. Si les totaux divergent, contrôler les filtres de lot et la présence d’anciens imports avant toute écriture.

## 6. Retrouver les modèles pour l’inférence

Les dossiers HDFS ne voyagent pas avec Git. Si les artefacts sont disponibles, préserver ensemble les sous-dossiers `model/`, `manifest.json` et `verification.json` de chaque modèle. Vérifier les chemins et rapports avec le [contrat ML](11_contrat_resultats_ml.md). La présence de fichiers ne démontre pas à elle seule qu’un modèle se recharge.

En l’absence d’artefacts, la restauration des scores est terminée à l’étape 5. Pour une reconstruction expressément autorisée sur un environnement neuf, valider d’abord l’étape 3, puis suivre uniquement « Sauvegarde des cinq modèles finaux » en classification et l’étape 4 en régression. Les scripts de sauvegarde ajoutent cinq chronométrages par tâche dans Hive. Les résultats réentraînés restent distincts des historiques. Ne pas attribuer au nouveau poste les performances mesurées lors de la sauvegarde initiale.

Pour le rapport Power BI, récupérer séparément le fichier `.pbix` et vérifier la source locale de [Power Query](../powerbi/benchmarks.pq). Les [applications existantes](visualisation.md) ont leurs propres prérequis.
