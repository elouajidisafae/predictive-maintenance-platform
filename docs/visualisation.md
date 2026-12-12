# Visualisation et reporting

## Visualisation ML — étapes 3 à 5

### 3. Inférence sur les trajectoires de test

Le [script Spark](../scripts/ml/score_trajectories.py) lit les tables de test `cmapss_prepared`. Il applique `add_temporal_features` séparément pour chaque jeu et moteur avant toute sélection du dernier cycle. La fenêtre de cinq cycles inclut le cycle courant et jusqu’à quatre cycles antérieurs. Les 171 entrées et leur ordre sont contrôlés avec les manifestes et les assembleurs. La classification recharge le modèle Spark et compare strictement la probabilité au seuil du manifeste. Le PipelineModel de régression inclut l’assemblage et, pour FD003 spécialisé, la standardisation apprise.

Le lot `test-w5_h30-20261212-v1` associe `final-20261212` à `regression-save-20261212`. Pour chaque cycle, la RUL réelle de référence est calculée après prédiction par `RUL finale + dernier cycle observé − cycle courant`. Ce calcul utilise les références NASA présentes dans PostgreSQL. Il ne fournit aucune entrée au modèle.

**Reproduction uniquement sur un poste disposant des dix artefacts**, des tables préparées, des exports historiques et de l’image Spark. Depuis la racine, exécuter un seul exemplaire à la fois. Le poste de référence est déjà alimenté.

```powershell
docker compose run --rm --no-deps -e POSTGRES_PASSWORD -e HADOOP_USER_NAME=hive -e TZ=UTC spark `
    /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 3g `
    --driver-class-path /opt/spark/hive-client/postgresql-42.7.8.jar `
    /opt/project/scripts/ml/score_trajectories.py
if ($LASTEXITCODE -ne 0) { throw 'Inférence interrompue' }
```

La table Hive `cmapss_ml_classification.trajectory_predictions` contient les deux sorties pour éviter deux copies des clés. Chaque jeu est vérifié avant écriture puis relu. Une reprise réutilise les jeux existants et refuse une population partielle. L’export vers `public.trajectory_predictions` dans `predictive_maintenance` passe par une table temporaire PostgreSQL puis contrôle l’égalité dans les deux sens avant validation de la transaction. La clé comprend le lot, le jeu, l’approche, le moteur et le cycle. Les huit tables ML antérieures restent séparées. Aucun ajustement et aucune optimisation.

```powershell
docker compose exec -T postgres psql -X -U maintenance_admin -d predictive_maintenance -c "
SELECT approach, count(*) AS lignes, count(DISTINCT (dataset,engine_id)) AS moteurs,
 count(*)-count(DISTINCT (dataset,engine_id,cycle)) AS doublons
FROM trajectory_predictions WHERE run_id='test-w5_h30-20261212-v1' GROUP BY approach ORDER BY approach;"
```

Chaque approche couvre 104 897 cycles et 707 moteurs sans doublon. Pour chaque dernier cycle, l’écart absolu de RUL prédite avec l’historique est au plus 10⁻⁸ cycle. Les nombres de classes différentes correspondent aux rapports HDFS, avec 0, 14, 2 et 0 différences en A, puis 5, 7, 1 et 3 en B de FD001 à FD004. Les empreintes des quatre tables de métriques et prédictions d’origine sont inchangées.

| Source au dernier cycle | Alertes A | Alertes B | Vrais positifs A | Vrais positifs B |
|---|---:|---:|---:|---:|
| Historique de référence | 170 | 169 | 140 | 142 |
| Nouvelle inférence | 176 | 163 | 140 | 141 |

Les 159 cas réellement critiques restent identiques. Les modèles sauvegardés ont été réentraînés lors d’une étape antérieure. Les alertes peuvent donc différer entre les pages.

### 4. FastAPI et PostgreSQL

Le [routeur ML](../apps/api/app/predictions.py) est enregistré dans [main.py](../apps/api/app/main.py). Les requêtes utilisent `psql` dans le conteneur PostgreSQL via `docker compose exec -T`, en lecture seule. Les paramètres sont validés et échappés par psql. Aucun port SQL supplémentaire à publier. L’utilisateur qui lance FastAPI doit avoir accès à Docker Desktop et à la configuration Compose du projet. Ce choix privilégie une démonstration locale et ajoute le coût d’un processus par requête. Conserver l’écoute sur localhost.

Après démarrage des deux serveurs selon les instructions ci-dessous, contrôler les routes depuis PowerShell.

```powershell
$base = 'http://127.0.0.1:8000/api/ml'
Invoke-RestMethod "$base/fleet/FD001?approach=B" | Select-Object critical,mean_rul,features,models
(Invoke-RestMethod "$base/history/FD001/1?approach=A").cycles.Count
```

FD001 global historique compte 21 alertes sur 100 moteurs. La trajectoire du moteur 1 contient 31 cycles. Les deux routes ont été contrôlées sur les quatre jeux en A et B. Un moteur absent renvoie 404. Un jeu ou une approche non admis renvoie 422. Les routes historiques de capteurs et de benchmarks conservent leurs sources CSV.

### 5. Vues React

Le [composant partagé](../apps/web/src/predictions.tsx) utilise les filtres de jeu et le sélecteur d’approche (A spécialisée, B globale). B est sélectionnée par défaut.

- **Vue d’ensemble** — anneau des classes historiques et flux Big Data. Les indicateurs de RUL et d’alerte concernent le jeu sélectionné. Les 171 variables et les dix modèles sont lus depuis les chronométrages PostgreSQL. Le compteur reflète les sauvegardes enregistrées, sans sonder HDFS en direct.
- **Historique moteur** — en mode Test, sélectionner un moteur pour consulter les RUL et le risque inférés à chaque cycle. Les pointillés montrent 30 cycles et le seuil de probabilité du modèle. Les séries de capteurs et corrélations restent disponibles.
- **Analyse de flotte** — en mode Test, histogramme par intervalles de 20 cycles, dix plus faibles RUL et tableau trié sur le périmètre choisi. Les estimations négatives sont conservées. Les alertes proviennent du classifieur historique et ne sont pas déduites de la RUL prédite.
- Les vues moteur et flotte s’ouvrent sur Test. En mode Entraînement, elles affichent uniquement l’exploration existante. HBase fournit le catalogue des moteurs. Les CSV locaux alimentent les agrégats de flotte et servent de repli.

## Étape 6 — Benchmarks

Dans la barre latérale, ouvrir **Benchmarks**, puis choisir Big Data, Classification ou Régression. Les trois onglets partagent le jeu FD001 à FD004. Un changement de jeu réinitialise les filtres ML. Le [composant React](../apps/web/src/benchmark-views.tsx) utilise ECharts et le [routeur FastAPI](../apps/api/app/ml_benchmarks.py) consulte les tables existantes en lecture seule. Aucun calcul Spark n’est déclenché par ces vues.

### Big Data

Chaque étude conserve les graphiques de base, la comparaison entre jeux, les répétitions, les médianes et le téléchargement CSV. Une visualisation calculée complète chaque étude à partir des trois répétitions des [archives](resultats-benchmarks/README.md).

| Étude | Calcul sur les médianes | Lecture |
|---|---|---|
| Stockage | 100 × (1 − octets Parquet / octets de référence) | Références Avro et ORC séparées |
| Accès ciblés | 100 × (1 − temps HBase / temps Parquet) | Valeur négative si HBase prend plus de temps |
| Scalabilité | 1 000 × lignes / durée médiane en ms | Débits ×1, ×2 et ×4, en lecture complète et en écriture |

Les performances ponctuelles ne représentent pas un parcours de toutes les lignes. Elles ne servent donc pas au calcul du débit.

### Classification

- Validation spécialisée par jeu : quatre configurations retenues parmi 23 essais. Rappel, précision, F1 et AUC sont disponibles à ce stade. La phase de seuils propose ensuite les valeurs retenues ou l’un des 17 seuils communs.
- Validation globale : les huit lignes par jeu comparent les quatre modèles au seuil de référence et aux seuils retenus. Les agrégats tous jeux ne sont pas additionnés aux résultats par jeu. Les AUC absentes ne sont pas affichées.
- La matrice indique la classe réelle en ligne et la classe prédite en colonne. En validation elle compte des cycles. Sur le test NASA elle compte des moteurs et se calcule à partir des classes archivées. Les deux GBT éventuels se distinguent par leur portée. Le comparatif spécialisé/global conserve les résultats du test historique, indépendamment du filtre de validation.
- Les chronométrages de validation proviennent des essais sélectionnés. Les temps partagés par plusieurs seuils ne sont pas additionnés. Les temps du test historique et de la validation globale sont indisponibles. Le graphique **Comparaison des temps de calcul Spark ML** affiche les temps disponibles des quatre algorithmes en secondes au-dessus des barres. Pour les autres phases, il indique que les durées ne sont pas archivées. Les chronométrages de sauvegarde restent stockés séparément.

### Régression

Comparer les quatre familles de modèles selon l’approche spécialisée A ou globale B. La validation affiche la RMSE. Sur le test, les erreurs RMSE et MAE se lisent en cycles à gauche, le R² sans unité à droite. Le mode avant/après utilise les synthèses de réglage à 171 variables. La validation de B porte sur les quatre jeux réunis. La durée de son entraînement est commune aux quatre jeux.

Le nuage de points représente les moteurs de test du modèle retenu à 171 variables avec la diagonale de prédiction parfaite. La variante à 24 variables n’a pas de prédictions individuelles archivées. Le comparatif des approches suit les gagnants de validation de la variante choisie. Le graphique **Comparaison des temps de calcul Spark ML** indique les durées d’entraînement et de prédiction des quatre algorithmes. La phase Validation utilise la prédiction de validation. Test NASA et Avant / après optimisation affichent la prédiction de test des modèles optimisés. Les inférences temporelles restent dans la page Historique moteur.

### Vérification depuis PowerShell

Avec FastAPI actif et les [exports PostgreSQL](11_contrat_resultats_ml.md) complets, lancer ces requêtes sans écriture.

```powershell
$base = 'http://127.0.0.1:8000/api/ml/benchmarks'
foreach ($ds in 'FD001','FD002','FD003','FD004') {
    $c = Invoke-RestMethod "$base/classification/$ds"
    $r = Invoke-RestMethod "$base/regression/$ds"
    "$ds  validation=$($c.validation.Count)  test=$($c.test.Count)  metriques=$($r.metrics.Count)  points=$($r.points.Count)"
}
```

Contrôles effectués sur le poste de référence : 99 lignes de validation et deux résultats de test en classification par jeu, 16 métriques de régression par jeu et respectivement 200, 518, 200 et 496 points de test pour les deux approches réunies. Chaque matrice finale totalise le nombre de moteurs correspondant. Les deux routes retournent aussi les chronométrages du spécialiste et du modèle global sauvegardés.

## Décisions validées

Power BI reste l’outil de reporting décisionnel. L’application web React complète le reporting avec des études comparatives interactives, l’exploration des moteurs et des simulations fondées sur les trajectoires NASA C-MAPSS. Le pipeline Big Data batch reste la source des données préparées et des résultats des modèles.

| Technologie | Responsabilité |
|---|---|
| React et TypeScript | Interface d’exploration, de simulation et de comparaison |
| Tailwind CSS et shadcn/ui | Styles et composants de l’interface |
| Apache ECharts | Graphiques interactifs |
| FastAPI | API REST, accès aux données et exploitation des modèles |
| PostgreSQL | Centralisation des données de reporting |
| Power BI | Une seule page Synthèse Big Data sur les benchmarks de stockage, accès et scalabilité |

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

La commande ci-dessus rend les quatre sous-ensembles disponibles dans **Historique moteur** et dans la simulation. Pour un premier essai limité à FD001, utiliser simplement `--dataset FD001`. Le job produit deux CSV locaux par jeu, par exemple `FD001-train.csv` et `FD001-test.csv`. Il ne fait que lire les tables Hive préparées. Les exports sous `data/visualisation` sont ignorés par Git. Ces fichiers alimentent HBase (7C) et restent disponibles pour la flotte et le repli local. L’API et Vite se lancent ensuite avec les commandes de la première livraison.

### Étape 7B — Uniformisation des historiques

Le 12 décembre 2026, seuls les deux exports FD001 comptaient 23 colonnes. Le script existant a relu les tables préparées avec `--dataset FD001` et un montage temporaire de `data/visualisation/check7b` à la place du dossier de destination de la commande précédente (avec `--no-deps -T`, métastore actif). Avant remplacement, comparaison ligne par ligne des identifiants, cycles et 21 capteurs avec les anciens CSV. Aucune différence sur 33 727 cycles. Les trois paramètres de fonctionnement proviennent directement des données préparées.

Les huit fichiers contiennent désormais `engine_id`, `cycle`, trois `operational_setting_*` et 21 `sensor_*`. Vérifications sur 265 256 lignes : valeurs numériques finies, cycles consécutifs à partir de 1 sans doublon par moteur et par fichier, effectifs conformes aux tables préparées. Les CSV locaux restent ignorés par Git. Sur un autre poste, utiliser l’export des quatre datasets ci-dessus.

| Dataset | Cycles train | Cycles test |
|---|---:|---:|
| FD001 | 20 631 | 13 096 |
| FD002 | 53 759 | 33 991 |
| FD003 | 24 720 | 16 596 |
| FD004 | 61 249 | 41 214 |

### Vérifier le module

- L’export FD001 doit annoncer 20 631 lignes d’entraînement et 13 096 lignes de test.
- Choisir **Historique moteur**, **FD001**, puis **Entraînement** et **Test** à tour de rôle. Chaque groupe doit proposer 100 moteurs.
- Sur un moteur, changer de capteur et déplacer le curseur jusqu’au dernier cycle affiché. La valeur doit correspondre à la colonne du capteur et au cycle dans le CSV exporté.
- Si un jeu n’a pas encore été exporté, l’interface indique que l’historique est indisponible. Le Benchmark Explorer reste utilisable avec ses propres CSV.

Cette livraison présente les valeurs historiques. Les prédictions de RUL et de risque seront intégrées à partir des sorties ML validées.

## Simulation historique

Dans **Historique moteur**, sélectionner un moteur et un capteur après l’export Hive. **Play** avance d’un cycle observé toutes les 500 ms. **Pause** conserve le cycle courant. **Reset** arrête la lecture et remet le curseur au premier cycle. Le déplacement manuel du curseur met la lecture en pause. La courbe rose foncé avance jusqu’au cycle courant, marqué par un point. La trajectoire complète reste visible en rose clair, avec la même échelle pendant la lecture. La barre sous le graphique indique le nombre de cycles parcourus. L’application s’arrête au dernier cycle observé et recommence au premier cycle lorsqu’on change de trajectoire ou de capteur.

Pour vérifier la simulation, lancer Play et observer le changement de cycle et de valeur, puis mettre en pause. Vérifier que le cycle reste fixe. Reprendre jusqu’au dernier cycle, vérifier l’arrêt automatique, puis utiliser Reset. L’intervalle de lecture règle la vitesse de la démonstration. Il ne représente pas le temps réel entre deux cycles NASA.

## Ancien comparateur CSV — référence technique

Le composant historique **Modèles ML** ne figure plus dans la navigation. La route `/api/models/{dataset}/{target}` renvoie une liste vide en l’absence du CSV facultatif. Les onglets actifs **Benchmarks → Classification** et **Régression** utilisent PostgreSQL via `/api/ml/benchmarks/`. Aucun export CSV supplémentaire n’est requis.

### Format historique du fichier facultatif

Le contrat historique utilise `data/visualisation/model-metrics.csv` en UTF-8, avec virgule comme séparateur et point décimal.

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

### Vérifier les vues actuelles

Dans **Benchmarks**, passer de **Classification** à **Régression**. Changer la phase et le dataset. Vérifier les durées sur les barres et le message d’indisponibilité pour le test NASA de classification.

## Navigation et utilité des écrans

La refonte s’appuie sur la fiche technique de visualisation. Elle utilise une palette rose dominante, des textes prune et des accents bleu-vert ou violets pour distinguer les séries.

| Écran | Comment l’utiliser | Ce que montrent les résultats |
|---|---|---|
| **Vue d’ensemble** | Sélectionner FD001 à FD004 et ouvrir un écran d’analyse depuis les raccourcis. | Volumes de référence validés par le pipeline, conditions de fonctionnement et tailles HDFS mesurées sur les trajectoires d’entraînement. Les compteurs couvrent les groupes d’entraînement et de test. |
| **Historique des capteurs** | Choisir un moteur et un signal, zoomer sur les cycles ou afficher une seconde courbe. Play, Pause, Reset et le sélecteur de vitesse pilotent la relecture. | Trajectoires mesurées, valeurs au cycle courant et matrice de Pearson par moteur. Les courbes comparées ont leurs propres échelles. Une corrélation proche de ±1 décrit une association linéaire et une série constante donne une corrélation indéfinie. |
| **Analyse de flotte** | Choisir un signal et la flotte entière ou plusieurs moteurs, puis parcourir les cycles. | Moyenne, minimum, maximum et nombre de moteurs observés à chaque cycle. Lorsqu’un moteur atteint la fin de sa trajectoire, il sort de l’agrégat. La composition de la flotte peut donc changer entre deux cycles. Le tableau résume chaque moteur sur ses cycles disponibles. |
| **Benchmarks** | Choisir Big Data, Classification ou Régression. Dans Big Data, sélectionner Stockage, Accès ciblés ou Scalabilité, puis un jeu et une métrique. | Les comparaisons utilisent les mesures archivées et affichent les nombres de lignes avec les médianes. Les répétitions et les CSV permettent de vérifier les écarts. Les facteurs ×2 et ×4 du benchmark de scalabilité utilisent des copies des trajectoires avec de nouveaux identifiants de moteur. |

L’entraînement contient les trajectoires jusqu’à la panne. Le test représente une observation arrêtée avant la panne. Le cycle correspond au numéro d’observation du moteur, indépendamment de la vitesse de relecture de l’interface. Les identifiants sont propres au jeu et au groupe sélectionnés.

Les huit historiques uniformisés contiennent les **trois réglages opérationnels**. Les exports précédents restent utilisables pour les 21 capteurs. L’analyse de flotte exploite les CSV exportés par Spark et calcule les agrégats descriptifs dans FastAPI. Les temps Spark, les débits et les comparaisons HBase–Parquet affichés dans les benchmarks doivent provenir des essais correspondants. Aucun temps de traitement de flotte n’est estimé depuis l’interface.

Pour une démonstration, commencer sur FD001, comparer deux capteurs d’un moteur, puis sélectionner deux moteurs dans la flotte et observer le nombre de moteurs présents au dernier cycle. Terminer dans les benchmarks en comparant le stockage de FD001 et FD004. React affiche aussi les prédictions de RUL et de risque ainsi que les comparaisons ML. Power BI synthétise les benchmarks Big Data.

## 7C — Accès ciblé aux historiques

Depuis la racine, après les huit exports de 7B et le démarrage de HDFS, exécuter sur un nouveau poste :

```powershell
docker compose --profile hbase up -d --wait --wait-timeout 300 zookeeper hbase
if ($LASTEXITCODE -ne 0) { throw 'HBase indisponible' }
.\.venv-visualisation\Scripts\python.exe -B apps/api/app/history_store.py
if ($LASTEXITCODE -ne 0) { throw 'Import HBase interrompu' }
```

Le [chargeur](../apps/api/app/history_store.py) crée la table HBase `cmapss_history_v1` si nécessaire. Chaque clé, par exemple `FD001-test-1`, contient dans `m:data` les cycles consécutifs à partir de 1. Chaque ligne du tableau JSON contient trois réglages puis les 21 capteurs dans l’ordre numérique. Huit clés suffixées `-index` listent les moteurs par jeu et groupe. Cette organisation convient aux trajectoires courtes C-MAPSS. Elle évite un scan de la flotte et lit toute la trajectoire pour un signal. Les temps des benchmarks archivés ne mesurent pas cette route HTTP.

Les clés identiques sont conservées, les absentes chargées et toute divergence interrompt la reprise. Vérification par relecture de 1 416 trajectoires et 265 256 cycles, plus les index. Le service REST est publié uniquement sur 127.0.0.1:18080. Conserver cet accès local car il autorise aussi les écritures. FastAPI privilégie HBase pour le catalogue, les signaux et les corrélations. Un avertissement dans le terminal indique le repli CSV en cas d’indisponibilité. Les agrégats descriptifs de flotte utilisent toujours les exports locaux.

```powershell
Invoke-RestMethod http://127.0.0.1:18080/cmapss_history_v1/FD001-test-1/m:data -Headers @{Accept='application/json'} | Select-Object -ExpandProperty Row | Select-Object key
(Invoke-RestMethod http://127.0.0.1:8000/api/engines/FD001/test/1/sensor_1)[0]
```

La première requête retourne une clé Base64. Le premier cycle du capteur 1 vaut 518,67.

## 7D — Inférence Spark ML à la demande

Dans **Analyse de flotte**, choisir **Test**, le jeu et l’approche. Le bouton **Lancer le traitement Spark ML** appelle la route ci-dessous. Pour un contrôle indépendant, utiliser cette commande à la place du bouton avec FastAPI et Docker actifs.

```powershell
$lot = Invoke-RestMethod -Method Post -Uri 'http://127.0.0.1:8000/api/ml/batch/FD001?approach=A' -Headers @{'X-Fleet-Action'='score'}
$lot.rows.Count
$lot.rows | Select-Object -First 3
```

Contrôles effectués avec 100 prédictions pour FD001 A et 259 pour FD002 B. [Le job](../scripts/ml/score_fleet.py) lit les derniers cycles de `cmapss_features.fd001_w5_h30_test_features` ou de la table du jeu choisi, recharge les deux modèles HDFS spécialisés (A) ou globaux (B) et réutilise le contrôle des 171 entrées et le seuil du manifeste. Le traitement couvre tout le jeu de test. La sélection de moteurs filtre ensuite les graphiques et le tableau. Les résultats restent en mémoire dans la page. **Retour aux résultats historiques** rétablit le comparatif PostgreSQL. Aucun entraînement ni écriture dans les tables ML.

Utiliser une seule instance FastAPI locale avec un seul processus. Pendant le calcul, la requête reste ouverte et un second lancement reçoit HTTP 409. Attendre la réponse avant de changer de page. En cas de 503, vérifier le terminal FastAPI, Docker, le métastore, les tables de variables et les modèles HDFS.

## Page de synthèse Power BI

La [configuration Power Query et le guide de la page Power BI](../powerbi/README.md) couvrent les douze CSV de benchmark FD001 à FD004. Ces résultats sont déjà dans le dépôt. Pour afficher les trajectoires et les réglages opérationnels de ces mêmes jeux dans React, exécuter l’export Hive avec `--dataset FD001 FD002 FD003 FD004`.
