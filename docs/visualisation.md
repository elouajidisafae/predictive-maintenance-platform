# Visualisation et reporting

## Décisions validées

Power BI reste l’outil de reporting décisionnel. L’application web React complète le reporting avec des études comparatives interactives, l’exploration des moteurs et des simulations fondées sur les trajectoires NASA C-MAPSS. Le pipeline Big Data batch reste la source des données préparées et des résultats des modèles.

| Technologie | Responsabilité |
|---|---|
| React et TypeScript | Interface d’exploration, de simulation et de comparaison |
| Tailwind CSS et shadcn/ui | Styles et composants de l’interface |
| Apache ECharts | Graphiques interactifs |
| FastAPI | API REST, accès aux données et exploitation des modèles |
| PostgreSQL | Centralisation des données de reporting |
| Power BI | Vue de synthèse, indicateurs métier et performances des modèles |

Les visualisations détaillées et interactives sont dans React. Power BI présente la synthèse métier. Le périmètre utilise un traitement batch et des simulations historiques, sans Kafka, WebSocket, Three.js ni jumeau numérique complexe.

## Modules

| Module | Périmètre | Dépendance |
|---|---|---|
| Benchmark Explorer | Comparer les résultats Big Data et ML par jeu, format, opération et volume | Les benchmarks Big Data sont disponibles. Les résultats ML seront intégrés après leur validation. |
| Engine Explorer | Explorer les capteurs, la RUL et le risque de panne d’un moteur | Les capteurs viennent des données historiques. La RUL prédite et le risque viennent des modèles. |
| Simulation interactive | Rejouer les cycles d’un moteur avec Play, Pause et Reset | Trajectoires historiques préparées |
| Model Comparator | Comparer les prédictions et les métriques de plusieurs modèles | Résultats Spark ML |
| Explainable AI | Présenter l’influence des variables pour les modèles compatibles | Sorties d’explicabilité disponibles |
| Maintenance Planner | Classer les moteurs par urgence et suggérer des interventions indicatives | Prédictions validées et règles de priorisation |

## Première livraison — Benchmark Explorer Big Data

L’API lit les [12 fichiers CSV archivés](resultats-benchmarks/README.md) en lecture seule. React utilise cette API pour filtrer les résultats de FD001 à FD004 et afficher les médianes, les graphiques et les répétitions. Le bouton **Exporter le CSV** télécharge le fichier de la sélection. Cette livraison fonctionne avec les résultats du dépôt, sans service Docker à démarrer.

### Lancer sur Windows

Prérequis techniques pour cette application. Python 3.10 ou ultérieur et Node.js 20.19 ou 22.12 ou ultérieur. Ouvrir deux terminaux PowerShell depuis la racine du dépôt.

Terminal 1, démarrer l’API.

```powershell
python -m venv .venv-visualisation
.\.venv-visualisation\Scripts\python.exe -m pip install -r .\apps\api\requirements.txt
.\.venv-visualisation\Scripts\python.exe -m uvicorn app.main:app --app-dir apps/api --reload
```

Terminal 2, installer puis démarrer l’interface.

```powershell
Set-Location .\apps\web
npm ci
npm run dev
```

Ouvrir l’URL indiquée par Vite, généralement `http://localhost:5173`. Vite transmet les requêtes `/api` à FastAPI sur le port 8000. La documentation REST est accessible à `http://127.0.0.1:8000/docs`.

### Vérifier les résultats

1. Sélectionner FD004 et **Stockage**. Le tableau **Répétitions** doit afficher 9 lignes. La médiane de taille Parquet doit correspondre à **2 216 978 octets**, affichée en octets dans le tableau et en Mo sur l’axe du graphique.
2. Sélectionner **Accès ciblés**. Le tableau doit compter 6 répétitions. Pour FD004, la lecture d’un cycle doit afficher **3,99 ms** pour HBase et **229,53 ms** pour Parquet dans la vue **Médianes**.
3. Sélectionner **Scalabilité**. Le tableau doit compter 18 répétitions. Le graphique doit présenter trois volumes et deux séries. Pour FD004, les volumes sont de 61 249, 122 498 et 244 996 lignes.
4. Exporter le CSV sélectionné et vérifier son en-tête et son nombre de mesures.
5. Depuis `apps/web`, exécuter `npm run build` pour vérifier TypeScript et produire le dossier de distribution.

## Deuxième livraison — Engine Explorer historique

Le module affiche les mesures d’un moteur par cycle. La sélection comprend le sous-ensemble FD001 à FD004, le groupe d’entraînement ou de test, le moteur et l’un des 21 capteurs. Le graphique montre la trajectoire complète et le curseur donne la valeur observée au cycle choisi. Le même identifiant dans deux jeux ou groupes désigne deux trajectoires indépendantes.

### Exporter les historiques depuis Hive

Depuis PowerShell à la racine du dépôt, démarrer le métastore et exporter les tables Parquet préparées avec le conteneur Spark du projet.

```powershell
docker compose up -d --wait --wait-timeout 300 hive-metastore
if ($LASTEXITCODE -ne 0) { throw 'Le métastore Hive ne répond pas.' }

$outputDir = New-Item -ItemType Directory -Force -Path .\data\visualisation
$mount = "$($outputDir.FullName):/opt/engine-history"

docker compose run --rm --volume $mount spark /opt/spark/bin/spark-submit `
    --master 'local[2]' --driver-memory 1g `
    /opt/project/scripts/visualisation/export_engine_history.py `
    --dataset FD001 FD002 FD003 FD004 --output-dir /opt/engine-history
if ($LASTEXITCODE -ne 0) { throw 'L’export Spark a échoué.' }
```

La commande ci-dessus rend les quatre sous-ensembles disponibles dans **Historique moteur** et dans la simulation. Pour un premier essai limité à FD001, utiliser simplement `--dataset FD001`. Le job produit deux CSV locaux par jeu, par exemple `FD001-train.csv` et `FD001-test.csv`. Il ne fait que lire les tables Hive préparées. Les exports sous `data/visualisation` sont ignorés par Git. FastAPI les lit à chaque sélection. L’API et Vite se lancent ensuite avec les commandes de la première livraison.

### Vérifier le module

- L’export FD001 doit annoncer 20 631 lignes d’entraînement et 13 096 lignes de test.
- Choisir **Historique moteur**, **FD001**, puis **Entraînement** et **Test** à tour de rôle. Chaque groupe doit proposer 100 moteurs.
- Sur un moteur, changer de capteur et déplacer le curseur jusqu’au dernier cycle affiché. La valeur doit correspondre à la colonne du capteur et au cycle dans le CSV exporté.
- Si un jeu n’a pas encore été exporté, l’interface indique que l’historique est indisponible. Le Benchmark Explorer reste utilisable avec ses propres CSV.

Cette livraison présente les valeurs historiques. Les prédictions de RUL et de risque seront intégrées à partir des sorties ML validées.

## Simulation historique

Dans **Historique moteur**, sélectionner un moteur et un capteur après l’export Hive. **Play** avance d’un cycle observé toutes les 500 ms. **Pause** conserve le cycle courant. **Reset** arrête la lecture et remet le curseur au premier cycle. Le déplacement manuel du curseur met la lecture en pause. La courbe rose foncé avance jusqu’au cycle courant, marqué par un point. La trajectoire complète reste visible en rose clair, avec la même échelle pendant la lecture. La barre sous le graphique indique le nombre de cycles parcourus. L’application s’arrête au dernier cycle observé et recommence au premier cycle lorsqu’on change de trajectoire ou de capteur.

Pour vérifier la simulation, lancer Play et observer le changement de cycle et de valeur, puis mettre en pause. Vérifier que le cycle reste fixe. Reprendre jusqu’au dernier cycle, vérifier l’arrêt automatique, puis utiliser Reset. L’intervalle de lecture règle la vitesse de la démonstration. Il ne représente pas le temps réel entre deux cycles NASA.

## Comparaison des modèles Spark ML

Le composant **Modèles ML** est préparé dans le code. Son entrée de navigation sera activée après intégration des résultats Spark ML.

### Préparer l’export

Exporter les métriques agrégées de la table Hive vers `data/visualisation/model-metrics.csv` après l’évaluation. Le dossier est ignoré par Git. Utiliser UTF-8, la virgule comme séparateur de colonnes et le point comme séparateur décimal. L’en-tête attendu est le suivant.

```csv
dataset,target,evaluation,model,metric,value
```

| Colonne | Valeur attendue |
|---|---|
| `dataset` | FD001, FD002, FD003 ou FD004 |
| `target` | `rul` pour la régression ou `panne_proche` pour la classification |
| `evaluation` | Identifiant du protocole commun aux modèles, par exemple `test-final-v1` |
| `model` | Nom du modèle ou de sa variante, identique pour toutes ses métriques |
| `metric` | Pour `rul`, `rmse`, `mae` ou `r2`. Pour `panne_proche`, `f1`, `precision`, `recall` ou `auc`. |
| `value` | Mesure numérique finie issue de l’évaluation |

L’export contient une ligne par combinaison jeu, cible, évaluation, modèle et métrique. Pour partager un identifiant d’évaluation, les modèles doivent utiliser les mêmes moteurs, la même cible et le même protocole de calcul. Documenter la population évaluée, l’horizon de panne et la définition des métriques de classification. Affecter un autre identifiant si le découpage, l’horizon ou le protocole change. RMSE et MAE sont exprimées en cycles.

### Vérifier dans React

Avec l’API et Vite démarrés, ouvrir **Modèles ML**. Choisir le jeu, la cible puis l’évaluation. Vérifier que plusieurs modèles apparaissent dans le tableau et que décocher un modèle le retire du graphique. Changer de métrique pour contrôler les unités et comparer quelques valeurs avec le CSV d’origine. Une métrique absente pour un modèle apparaît sous la forme d’un tiret dans le tableau. Les prédictions moteur par moteur pourront être ajoutées après l’export correspondant.

## Navigation et utilité des écrans

La refonte s’appuie sur la fiche technique de visualisation. Elle utilise une palette rose dominante, des textes prune et des accents bleu-vert ou violets pour distinguer les séries.

| Écran | Comment l’utiliser | Ce que montrent les résultats |
|---|---|---|
| **Vue d’ensemble** | Sélectionner FD001 à FD004 et ouvrir un écran d’analyse depuis les raccourcis. | Volumes de référence validés par le pipeline, conditions de fonctionnement et tailles HDFS mesurées sur les trajectoires d’entraînement. Les compteurs couvrent les groupes d’entraînement et de test. |
| **Historique des capteurs** | Choisir un moteur et un signal, zoomer sur les cycles ou afficher une seconde courbe. Play, Pause, Reset et le sélecteur de vitesse pilotent la relecture. | Trajectoires mesurées, valeurs au cycle courant et matrice de Pearson par moteur. Les courbes comparées ont leurs propres échelles. Une corrélation proche de ±1 décrit une association linéaire et une série constante donne une corrélation indéfinie. |
| **Analyse de flotte** | Choisir un signal et la flotte entière ou plusieurs moteurs, puis parcourir les cycles. | Moyenne, minimum, maximum et nombre de moteurs observés à chaque cycle. Lorsqu’un moteur atteint la fin de sa trajectoire, il sort de l’agrégat. La composition de la flotte peut donc changer entre deux cycles. Le tableau résume chaque moteur sur ses cycles disponibles. |
| **Benchmarks** | Choisir Stockage, Accès ciblés ou Scalabilité, puis un jeu, une métrique et éventuellement un second jeu. | Les comparaisons utilisent les mesures archivées et affichent les nombres de lignes avec les médianes. Les répétitions et les CSV permettent de vérifier les écarts. Les facteurs ×2 et ×4 du benchmark de scalabilité utilisent des copies des trajectoires avec de nouveaux identifiants de moteur. |

L’entraînement contient les trajectoires jusqu’à la panne. Le test représente une observation arrêtée avant la panne. Le cycle correspond au numéro d’observation du moteur, indépendamment de la vitesse de relecture de l’interface. Les identifiants sont propres au jeu et au groupe sélectionnés.

Pour accéder aux **trois réglages opérationnels**, relancer l’export Hive de la section précédente. Les exports précédents restent utilisables pour les 21 capteurs. L’analyse de flotte exploite les CSV exportés par Spark et calcule les agrégats descriptifs dans FastAPI. Les temps Spark, les débits et les comparaisons HBase–Parquet affichés dans les benchmarks doivent provenir des essais correspondants. Aucun temps de traitement de flotte n’est estimé depuis l’interface.

Pour une démonstration, commencer sur FD001, comparer deux capteurs d’un moteur, puis sélectionner deux moteurs dans la flotte et observer le nombre de moteurs présents au dernier cycle. Terminer dans les benchmarks en comparant le stockage de FD001 et FD004. Les sorties ML permettront ensuite d’ajouter la prédiction de RUL et de risque, le classement de maintenance, l’explicabilité et les comparaisons entre modèles. Power BI reste dédié à la synthèse décisionnelle.

## Page de synthèse Power BI

La [configuration Power Query et le guide de la page Power BI](../powerbi/README.md) couvrent les douze CSV de benchmark FD001 à FD004. Ces résultats sont déjà dans le dépôt. Pour afficher les trajectoires et les réglages opérationnels de ces mêmes jeux dans React, exécuter l’export Hive avec `--dataset FD001 FD002 FD003 FD004`.
