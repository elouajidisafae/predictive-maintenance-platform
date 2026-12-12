# Contexte de reprise du projet dans Codex Desktop

**12 décembre 2026 · Restructuration, étape 7.** Le pipeline Big Data et les deux tâches ML sont intégrés localement jusqu’à PostgreSQL. Les étapes 1 à 5 de la restructuration ont couvert la protection des archives, le rangement des résultats, les scripts et SQL, puis la documentation Big Data et ML. L’étape 6 ajoute le [README](../README.md), la [reproduction](reproduction.md) et la [démonstration](demonstration.md). Le contrôle final couvre le contenu Git, les archives, les références et la configuration. La visualisation ML reste hors de cette étape.

## 1. Reprendre dans le bon dépôt

- Dépôt GitHub : `elouajidisafae/predictive-maintenance-platform`.
- Répertoire Windows utilisé : `C:\Users\safae\predictive-maintenance-platform`.
- Branche de travail : `feature/setup-environnement`. Le commit de départ de la restructuration est `2f5aadbc54db311dce56ba1bae40c0a68c109012` (`2f5aadb`, comparaison des modèles globaux et évaluation du GBT).
- La branche de la binôme est `feature/feature-engineering`. Le Feature Engineering a été intégré dans `f9d007d`. Les sources originales de régression, les journaux et le tutoriel transférés ont été comparés au commit `03e9f74`. Ces repères historiques ne garantissent pas les pointes distantes actuelles.
- Environnement choisi : **Windows 11 et PowerShell**, Docker Desktop en conteneurs Linux avec WSL2. Les scripts Spark utilisent le Python du conteneur. L’environnement `.venv-visualisation` est réservé au serveur web local.
- À l’ouverture dans Codex Desktop, vérifier le répertoire, la branche, les changements locaux et le dernier commit avant toute synchronisation. Sur Windows, des modifications locales de `.env.example` ont déjà été observées. Leur présence actuelle est à vérifier avant un pull.

```powershell
Set-Location "$HOME\predictive-maintenance-platform"
git status --short --branch
git log -1 --oneline
```

### État Git et fichiers propres à chaque poste

- Contrôler les modifications locales à chaque reprise et vérifier le [manifeste des 69 fichiers](../data/README.md). La version restructurée inclut les scripts et résultats historiques de régression.
- Conserver `.env`, les fichiers NASA sous `data/raw`, les CSV intermédiaires, les données de visualisation, le rapport local `powerbi/Synthese_Big_Data.pbix` et les volumes Docker. Ils ne sont pas couverts par le clonage. Les mesures consommées par FastAPI et Power Query restent sous `docs/resultats-benchmarks`.
- Les commandes de création sont dans `scripts/ml/sql` et les migrations dans `scripts/ml/migrations`. Les contrôles et exports Python sont dans les dossiers de chaque tâche. Aucun besoin de rejouer les migrations sur les tables déjà alimentées.

## 2. Architecture et stack

Le [schéma général](../README.md) distingue les résultats archivés, les modèles stockés dans HDFS et les flux en préparation. Les [justifications de stockage](resultats-benchmarks/README.md) sont intégrées aux résultats des benchmarks.

- **Infrastructure** : Docker Compose, HDFS 3.4.2, Hive 4.0.1 (métastore et HiveServer2), Spark 4.0.1, PostgreSQL 16, HBase 2.6.4 et ZooKeeper 3.9.4. HBase et ZooKeeper utilisent le profil `hbase`. Spark utilise son profil et NumPy 1.26.4 installé dans son image. PostgreSQL héberge le métastore et le contrat de reporting. Voir [Compose](../compose.yaml), [infrastructure](03_infrastructure.md) et [Dockerfile Spark](../docker/spark/Dockerfile).
- **Stockage** : conserver Parquet pour les traitements batch et les scans Spark/Hive. HBase est pertinent pour les accès ciblés à un cycle ou à l’historique d’un moteur, d’après les benchmarks. L’historique moteur utilise HBase via REST local, avec repli CSV. Voir [résultats des benchmarks](resultats-benchmarks/README.md).
- **Visualisation** : conserver Power BI pour les KPI et le reporting décisionnel. La stack retenue pour l’exploration est React + TypeScript, Tailwind CSS, shadcn/ui et Apache ECharts, avec FastAPI. Les quatre pages existantes et les fonctionnalités déjà livrées sont à préserver. L’extension ML se fait par enrichissement. Kafka, WebSocket, Three.js et un jumeau numérique complexe restent hors périmètre. Voir [documentation de la visualisation](visualisation.md).

### Étapes Big Data déjà réalisées

Les infrastructures sont en place et ont été testées. Les quatre jeux ont été explorés, convertis, chargés dans HDFS, enregistrés dans Hive et préparés avec Spark. Les tables `train`, `test` et `rul` préparées utilisent Parquet. Les benchmarks archivés contiennent **36 mesures de stockage** (Avro, ORC, Parquet), **24 mesures d’accès ciblés** (Parquet, HBase) et **72 mesures de scalabilité** (Parquet, HBase). Les résultats servent déjà à la synthèse Power BI.

| Étape | Emplacements |
|---|---|
| Exploration et ingestion | [scripts/04_exploration](../scripts/04_exploration/), [scripts/05_ingestion](../scripts/05_ingestion/), `/data/raw/cmapss` dans HDFS |
| Préparation | [scripts/06_preparation](../scripts/06_preparation/), `cmapss_prepared`, `/data/prepared/cmapss` dans HDFS |
| Feature Engineering | [build_features.py](../scripts/10_feature_engineering/build_features.py), `cmapss_features`, `/data/features/cmapss` dans HDFS |
| Classification et import | [scripts/11_classification](../scripts/11_classification/), [data/classification](../data/classification/), [tutoriel](11_classification.md) |
| Contrats de données ML | [DDL Hive](../scripts/ml/sql/create_hive_tables.sql), [DDL PostgreSQL](../scripts/ml/sql/create_postgres_tables.sql), [contrat des résultats](11_contrat_resultats_ml.md) |

## 3. Classification — protocole et références

- Jeux `FD001` à `FD004`. Entrées `w5_h30` : **171 variables** avec 3 réglages opérationnels, 21 capteurs bruts et 147 variables temporelles. Chaque capteur fournit moyenne, minimum, maximum, écart-type, étendue, pente et delta calculés sur l’historique disponible. Fenêtre glissante causale de cinq cycles. Aucun scaler commun explicite dans le pipeline.
- La cible `failure_risk` vaut 1 si la RUL réelle est inférieure ou égale à 30 cycles. Les identifiants, le cycle et les cibles sont exclus du vecteur. Sur l’entraînement, la RUL est déduite de la durée de vie complète. Sur le test, la RUL est fournie par NASA et la prédiction porte sur le dernier cycle observé.
- Découpage **par moteur**, graine 42, avec environ 20 % des moteurs en validation. Les couples entraînement/validation sont FD001 **80/20**, FD002 **208/52**, FD003 **80/20**, FD004 **199/50**. Le modèle global réunit les partitions de chaque jeu après leur séparation, soit **567 moteurs et 128 624 cycles** d’entraînement, **142 moteurs et 31 735 cycles** de validation. La clé logique d’un moteur est `(dataset, engine_id)`.
- Priorité au rappel pour limiter les faux négatifs. Par rapport à la référence de la comparaison, la précision peut baisser d’au plus **5 points** et le F1 d’au plus **2 points**. À rappel égal, départager par F1 puis précision. Pour le classement global, utiliser le rappel calculé sur tous les cycles de validation et conserver aussi les scores par jeu.
- Réserver le test à l’évaluation des configurations figées. Le réentraînement final utilise toutes les trajectoires NASA d’entraînement de chaque périmètre. Aucun hyperparamètre ni seuil n’a été choisi à partir des scores de test.

### Expériences réalisées et artefacts

| Phase | Résultat | Source locale |
|---|---|---|
| Comparatif avec/sans Feature Engineering | 32 essais, le F1 augmente dans 15 comparaisons sur 16 avec les variables temporelles. | [Protocole de classification](11_classification.md) |
| Hyperparamètres spécialisés | 23 entraînements distincts par jeu au seuil 0,50, soit 92. | `data/classification/02_hyperparametres/FD001-20261212-003217/` et `FD002-20261212-001527/` à `FD004-20261212-001527/`. Chaque dossier contient `trials.csv`, `comparison.csv` et `input-fingerprint.json`. |
| Seuils spécialisés | 272 mesures, 17 seuils de 0,10 à 0,90 pour chaque couple jeu/modèle. | [Résultats du poste Windows](../data/classification/03_seuils/thresholds-20261212-094750/). Ce dossier est la référence, et remplace l’ancienne archive `seuils-validation`. |
| Premier test NASA | Quatre spécialistes face à une régression logistique globale au seuil 0,35, utilisée comme point de comparaison. | [test-final](../data/classification/05_evaluations_finales/test-final/) |
| Comparaison globale réduite | Une configuration FD002 par algorithme, quatre entraînements de validation puis 16 mesures sur les seuils 0,25, 0,35, 0,40 et 0,50. Le gagnant est réentraîné une fois pour le test. | [global-validation](../data/classification/04_validation_globale/global-validation/) et [global-test-final](../data/classification/05_evaluations_finales/global-test-final/) |

### Configurations finales et résultats

| Périmètre | Algorithme | Paramètres | Seuil |
|---|---|---|---:|
| FD001 | GBT | `maxDepth=3, maxIter=20, stepSize=0.1` | 0,35 |
| FD002 | Arbre de décision | `maxDepth=10, minInstancesPerNode=5` | 0,10 |
| FD003 | GBT | `maxDepth=3, maxIter=20, stepSize=0.05` | 0,25 |
| FD004 | Régression logistique | `maxIter=100, regParam=0, elasticNetParam=0` | 0,35 |
| Global retenu | GBT | `maxDepth=5, maxIter=50, stepSize=0.1` | 0,35 |

Le GBT global obtient **85,14 % de rappel**, **84,62 % de précision** et **0,8488 de F1** sur la validation combinée. Les scores NASA portent sur **707 moteurs**, dont **159 à risque**. Le GBT global en détecte **142**, les spécialistes **140** et la première régression logistique globale **134**. Le GBT global gagne en rappel sur FD002 et FD004. Son F1 est inférieur à celui du spécialiste sur FD001 et FD004. [Modèle global figé](../data/classification/04_validation_globale/global-validation/selected-model.json) · [Scores de test par jeu](../data/classification/05_evaluations_finales/global-test-final/comparison.csv)

La recherche globale est volontairement réduite. Le classement compare quatre configurations présélectionnées avec une seule séparation par moteur. La validation porte sur tous les cycles observés des moteurs réservés et le test sur le dernier cycle. Les deux résultats répondent à des usages différents. Les ajustements historiques n’ont pas été conservés. Le fichier `selected-model.json` conserve seulement la configuration.

### Régression — campagne intégrée

Le lot [lot1_v1](../data/regression/lot1_v1/) conserve les quatre CSV, neuf journaux, le README du transfert et les cinq configurations gagnantes. Voir [la méthode originale](12_ml_regression.md) et [l’intégration locale](12_integration_regression.md). L’approche A ajuste quatre spécialistes et B un modèle global. Les modèles conservés minimisent la RMSE de validation dans la variante à 171 entrées. Les résultats des 24 entrées restent archivés, y compris les cas où cette variante obtient une erreur plus faible.

En régression, la séparation globale intervient après union et la sauvegarde conserve la partition d’apprentissage. En classification, l’union globale respecte les découpages par jeu et les ajustements finaux utilisent toutes les trajectoires d’entraînement. Ne pas interchanger ces protocoles.

## 4. Dernier point atteint sur le poste Windows

**Les deux imports finaux dans Hive ont été confirmés par les journaux utilisateur.** Pour chacun, Spark a vérifié **8 lignes de métriques** et **1 414 prédictions** dans `cmapss_ml_classification`.

| Identifiant d’import à utiliser comme préfixe | Source | Statut |
|---|---|---|
| `nasa-test-final-20261212` | `data/classification/05_evaluations_finales/test-final` | Confirmé. Spécialistes et régression logistique globale. |
| `nasa-test-global-gbt-20261212` | `data/classification/05_evaluations_finales/global-test-final` | Confirmé. Spécialistes et nouveau GBT global. C’est l’expérience à privilégier pour la suite. |

Les quatre tables Hive sont alimentées pour chaque tâche. PostgreSQL contient les métriques et prédictions de référence. L’étape 2 de visualisation a transféré les chronométrages et les résultats de réglage depuis Hive. Les étapes 3 à 5 de [visualisation](visualisation.md) ont ajouté 209 794 lignes temporelles dans une table dédiée, deux routes de lecture et six visualisations dans les trois pages React. L’étape 6 ajoute les trois onglets Benchmarks et leurs filtres. Les étapes 7A à 8 couvrent la stabilisation de HiveServer2, les historiques HBase, l’inférence Spark ML à la demande et la documentation. La validation technique locale (9) a confirmé le rechargement des dix modèles et la concordance des 1 414 prédictions de dernier cycle avec les inférences Hive. La restauration sur un ordinateur vierge reste à tester. Pour les volumes et les commandes de contrôle, consulter le [contrat ML](11_contrat_resultats_ml.md). Les 1 414 rapprochements entre tâches couvrent 707 moteurs pour chacune des deux approches. Aucun écart entre la cible réelle et `RUL <= 30`.

- **Classification** — PostgreSQL contient le second comparatif exclusivement (8 métriques, 1 414 prédictions). Les cinq modèles sauvegardés sous `/data/models/classification/w5_h30/final-20261212` proviennent du réentraînement. Le GBT sauvegardé détecte 141 risques contre 142 historiquement. Consulter les [écarts par jeu](11_classification.md). Le mode `--verify-only` de ce script de sauvegarde peut publier des chronométrages manquants dans Hive.
- **Régression** — PostgreSQL contient 64 métriques et 1 414 prédictions du lot historique. Les cinq pipelines sous `/data/models/regression/w5_h30/regression-save-20261212` comprennent les transformations ajustées. Les quatre forêts reproduisent les prédictions archivées et l’écart maximal du modèle linéaire FD003 est de 9,28 × 10⁻¹² cycle. Chaque dossier de modèle conserve `model/`, `manifest.json` et `verification.json`.

Repères de dépannage déjà constatés :

- Beeline a réussi le DDL après l’échappement de la colonne réservée `precision` dans Hive. Un `COUNT(*)` Beeline a ensuite échoué dans MapReduce, tandis que Spark SQL a réussi à lire les mêmes tables. Utiliser Spark SQL pour les contrôles de comptage sur ce poste.
- Le Python du conteneur rejette le suffixe `Z` dans l’argument de date de l’import. Utiliser un offset explicite, par exemple `2026-12-12T10:38:42+00:00`.
- Construire Spark une fois après un changement d’image, garder Hive/HDFS actifs et utiliser `docker compose run --rm --no-deps` pour éviter de redémarrer les dépendances. NumPy est désormais intégré à l’image. Un affichage de couches Hive `CACHED` indique la réutilisation du cache de construction.

## 5. Suite à reprendre après validation

1. Le parcours d’installation sur un ordinateur neuf reste à tester en environnement distinct. Sur le poste existant, privilégier les vérifications en lecture seule du guide de démonstration.
2. Préserver les historiques et les nouvelles inférences séparément. Les lots Spark ML sont temporaires. Power BI conserve uniquement la page Synthèse Big Data.
3. Livrables du module — conserver les captures d’installation, le dépôt reproductible, le rapport tutoriel, les références et la vidéo de dix minutes maximum. Voir les [commandes du rapport](commandes-pour-le-rapport.md) et le [déroulé vidéo](demonstration.md).

## 6. Consignes de travail à conserver

- Travailler sur `feature/setup-environnement` et préserver `main`, la branche et les fichiers de la collègue, ainsi que les modifications locales de l’utilisateur.
- Procéder étape par étape. Avant une nouvelle intervention, présenter l’objectif, les actions, les commandes et les fichiers concernés, puis attendre la validation. Après réalisation, montrer les vérifications et proposer un message de commit. Commit, push et merge nécessitent l’accord de l’utilisateur.
- Respecter les choix validés et la structure des dossiers. Documenter chaque procédure avec les commandes PowerShell, les résultats et les difficultés rencontrées. Réutiliser les scripts, données et configurations existants avant de réentraîner ou de reconstruire des artefacts.
- Les tests NASA ne servent pas à modifier les modèles. Les deux expériences finales restent traçables par leurs identifiants. Distinguer systématiquement exécution locale, fichiers versionnés et résultat vérifié sur le poste Windows.
- Préserver les fonctionnalités Big Data, les pages React actuelles et le rapport Power BI. Toute extension de périmètre ou de technologie fait l’objet d’une décision explicite.
