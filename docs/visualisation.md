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
