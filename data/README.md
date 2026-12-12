# Données et intégrité des archives

## Étape 2 — retrouver les résultats par phase

Les liens ci-dessous partent de ce fichier. Les commandes se lancent à la racine du dépôt. Les noms des exécutions restent inchangés pour conserver les références `source_run`. Seuls les répertoires parents des huit archives de classification ont changé. Monter `data/classification` dans `/opt/results` pour les lecteurs Spark de ces archives. Les deux contrôles de régression utilisent les empreintes de la phase 02.

### Classification

| Phase | Source et portée |
|---|---|
| 01 · Comparaison initiale | [Compte rendu](../docs/11_classification.md) et [synthèse](../docs/synthese-classification.md). Les 32 résultats individuels avec et sans variables temporelles ne sont pas disponibles sous forme de lot CSV complet. |
| 02 · Hyperparamètres | [Quatre exécutions](classification/02_hyperparametres/), chacune avec 23 essais, 8 lignes de comparaison et une empreinte des entrées. |
| 03 · Seuils | [Validation par jeu](classification/03_seuils/thresholds-20261212-094750/), 272 évaluations. Le tableau consolidé reprend les comparaisons par jeu. Éviter de les compter deux fois. |
| 04 · Sélection globale | [Validation globale](classification/04_validation_globale/global-validation/), 16 évaluations agrégées et 32 lignes par jeu au total. La sélection est figée avant le test NASA. |
| 05 · Test NASA | [Premier comparatif](classification/05_evaluations_finales/test-final/) avec logistique globale, puis [référence](classification/05_evaluations_finales/global-test-final/) avec GBT global. Chaque comparatif couvre les mêmes 707 moteurs sous deux approches. |

Pour la restitution historique, utiliser `nasa-test-global-gbt-20261212`. Ne pas additionner les spécialistes des deux comparatifs. Les contrôles après sauvegarde restent dans les fichiers `verification.json` sous `/data/models/classification/w5_h30/final-20261212/` sur HDFS. Le GBT historique détecte 142 moteurs à risque sur 159, le modèle sauvegardé en détecte 141.

### Régression et benchmarks

Le [lot historique lot1_v1](regression/lot1_v1/) conserve son organisation de transfert. Les [neuf journaux](regression/lot1_v1/logs/) documentent, pour FD001 puis les approches A (spécialisée) et B (globale), les phases `baseline`, `tuning` et `eval`. Le fichier `winning_models_summary.json` décrit les configurations retenues. Les quatre CSV contiennent 64 métriques, 64 mesures de performance, 32 synthèses de réglage et 1 414 prédictions. Les [contrôles du réentraînement](../docs/12_integration_regression.md) se rapportent à `/data/models/regression/w5_h30/regression-save-20261212/` sur HDFS. Ils restent séparés des CSV.

Les [benchmarks de stockage, d’accès et de scalabilité](../docs/resultats-benchmarks/) restent à leur emplacement unique pour conserver les chemins de [FastAPI](../apps/api/app/main.py) et de [Power Query](../powerbi/benchmarks.pq). Sur un autre poste, vérifier le chemin local de Power Query.

### Vérification locale sans Spark

Exécuter aussi le contrôle SHA-256 ci-dessous. Les deux comparatifs doivent afficher chacun 8 lignes de métriques et 1 414 prédictions.

```powershell
Get-ChildItem data/classification/05_evaluations_finales -Directory | ForEach-Object {
    $metrics = Import-Csv -LiteralPath (Join-Path $_.FullName 'comparison.csv')
    $files = Get-ChildItem -LiteralPath $_.FullName -Filter '*-predictions.csv'
    $predictions = Import-Csv -LiteralPath $files.FullName
    "$($_.Name)  $($metrics.Count)  $($predictions.Count)"
}
Get-ChildItem data/regression/lot1_v1 -Filter '*.csv' | ForEach-Object {
    "$($_.Name)  $(@(Import-Csv -LiteralPath $_.FullName).Count)"
}
```

## Étape 1 de la restructuration — 12 décembre 2026

Le [manifeste SHA-256](SHA256SUMS) fixe la référence avant déplacement. Il contient 69 chemins relatifs à la racine du dépôt et les empreintes des octets originaux.

| Périmètre | Fichiers | Rôle |
|---|---:|---|
| [Classification](classification/) | 36 | CSV, configurations et empreintes d’entrée des expériences archivées |
| [Régression](regression/lot1_v1/) | 15 | 4 CSV, 9 journaux UTF-16, synthèse JSON et README du transfert |
| [Benchmarks](../docs/resultats-benchmarks/) | 12 | Mesures de stockage, d’accès et de scalabilité |
| [Scripts originaux](../scripts/12_ml_regression/) et [documentation](../docs/12_ml_regression.md) | 6 | Cinq scripts et le tutoriel de la binôme, identiques au commit `03e9f74` |

Les neuf journaux sont aussi identiques aux originaux de ce commit. Les scripts d’intégration évolutifs restent hors du manifeste. Lors d’un déplacement validé, mettre à jour uniquement les chemins concernés et les règles Git associées. Conserver les empreintes puis refaire le contrôle. En cas de divergence, rechercher la cause avant de poursuivre.

### Contrôle PowerShell depuis la racine

```powershell
$fichiers = Get-Content -LiteralPath data/SHA256SUMS
foreach ($ligne in $fichiers) {
    $empreinte, $chemin = $ligne -split '  ', 2
    if ((Get-FileHash -LiteralPath $chemin -Algorithm SHA256 -ErrorAction Stop).Hash -ne $empreinte) {
        throw "Contenu différent : $chemin"
    }
}
"$($fichiers.Count) empreintes vérifiées"
```

### Précautions Git et installation

- `.env.example` contient une variable vide. Sur un nouveau poste, suivre la [préparation de l’environnement local](../docs/03_infrastructure.md) pour produire un secret dans `.env`. Conserver le fichier existant sur un poste déjà configuré. Les règles d’exclusion ne retirent pas un fichier déjà suivi.
- Le réglage Windows `core.autocrlf=true` peut modifier les octets au prochain clonage. Les [attributs Git](../.gitattributes) conservent le lot transféré tel quel et précisent les fins de ligne de restitution pour les résultats déjà versionnés. Les empreintes sont calculées sur les fichiers de travail.
- Les données NASA brutes, les CSV intermédiaires, les exports locaux de visualisation, le rapport Power BI et les éventuelles copies locales des modèles sont ignorés. Prévoir leur transfert ou leur régénération séparément. Le manifeste ne sauvegarde ni les volumes Docker ni les artefacts HDFS.

```powershell
git branch --show-current
git check-ignore -v .env .venv-visualisation data/raw data/staging data/visualisation powerbi/Synthese_Big_Data.pbix
git check-attr text eol -- data/regression/lot1_v1/model_predictions.csv data/classification/02_hyperparametres/FD001-20261212-003217/input-fingerprint.json
git diff --check
docker compose config --quiet
```

Sur le poste de référence, les 69 empreintes ont été vérifiées. Les filtres Git ont été contrôlés avec `git cat-file --filters` pour les fichiers suivis et par comparaison de `git hash-object` avec et sans filtres pour les nouveaux fichiers. Aucun entraînement ni benchmark n’est nécessaire.
