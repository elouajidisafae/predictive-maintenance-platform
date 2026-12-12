# Démonstration du pipeline en 9 min 30

Objectif de la vidéo : suivre une observation depuis les capteurs jusqu’aux résultats des deux tâches ML et montrer comment distinguer les scores historiques des artefacts sauvegardés. Les 30 secondes restantes donnent une marge sur la limite de 10 minutes.

## Avant l’enregistrement

Ouvrir PowerShell à la racine, le [schéma du README](../README.md), les [médianes](resultats-benchmarks/README.md) et la [synthèse de classification](synthese-classification.md). Préparer les sorties ci-dessous dans des onglets distincts. Masquer les notifications et ne jamais afficher le contenu de `.env` ou la configuration Compose résolue avec les secrets. Les commandes supposent un environnement alimenté.

```powershell
docker compose --profile "*" config --quiet
docker compose ps postgres namenode datanode hive-metastore hive-server
```

Les cinq services doivent être opérationnels. Si le poste est vide, préparer la [restauration](reproduction.md) avant le tournage. Si un service est indisponible, montrer les CSV et annoncer qu’il s’agit d’archives locales. Ne pas présenter une capture antérieure comme une requête en direct.

## 0:00 à 0:45 · Question métier

Montrer le schéma. « Combien de cycles reste-t-il au moteur ? Faut-il déclencher une alerte à 30 cycles ? » Expliquer que la RUL est numérique et que l’alerte réelle vaut 1 si cette RUL est inférieure ou égale à 30. Le seuil probabiliste du modèle est un paramètre différent.

## 0:45 à 2:00 · Des TXT à Hive

```powershell
Get-ChildItem data/raw -Filter '*.txt' | Select-Object Name
Get-Content data/raw/train_FD001.txt -TotalCount 1
docker compose exec -T namenode hdfs dfs -ls /data/raw/cmapss
docker compose exec -T hive-server beeline -u jdbc:hive2://localhost:10000/default -n hive --silent=true -e "SHOW TABLES IN cmapss_prepared; SHOW TABLES IN cmapss_features;"
```

Montrer les trois fichiers par jeu, les quatre dossiers HDFS et les tables préparées. Expliquer que Hive décrit les données et que Spark lit les fichiers Parquet dans HDFS. Les 160 359 cycles d’entraînement servent aux deux tâches.

## 2:00 à 3:10 · Pourquoi Parquet et où intervient HBase ?

Ouvrir les [médianes de stockage](resultats-benchmarks/stockage/README.md) et les [mesures d’accès](resultats-benchmarks/acces/README.md). Sur FD004, Parquet occupe 2 216 978 octets contre 4 469 070 pour ORC. Sur FD001, la lecture ciblée d’un cycle prend 13,13 ms via HBase contre 338,75 ms via Spark et Parquet. Préciser que ces chiffres proviennent de trois répétitions à ressources fixes. Montrer le rapport Power BI existant si disponible, en précisant qu’il porte sur les benchmarks.

## 3:10 à 4:10 · Variables et prévention des fuites

```powershell
docker compose exec -T namenode hdfs dfs -ls /data/features/cmapss
```

Montrer `w5_h30`. Les cinq derniers cycles disponibles alimentent les variables temporelles. Les 24 entrées brutes et les 147 variables dérivées donnent 171 entrées. Les moteurs d’entraînement et de validation sont séparés. Chaque trajectoire de test fournit une seule évaluation au dernier cycle observable.

## 4:10 à 5:35 · Classification

```powershell
Import-Csv data/classification/04_validation_globale/global-validation/finalists.csv |
    Format-Table model_name,threshold,recall,precision,f1_score
Import-Csv data/classification/05_evaluations_finales/global-test-final/comparison.csv |
    Format-Table dataset,scope,model_name,threshold,fn,tp,f1_score
```

Montrer les quatre finalistes. Le GBT global a été retenu au seuil de 0,35 sur validation avec une priorité au rappel et des limites de perte de précision et de F1. Les lignes du second tableau concernent le test NASA. Le suffixe de l’approche distingue le GBT spécialisé du GBT global.

## 5:35 à 6:50 · Régression

```powershell
Import-Csv data/regression/lot1_v1/model_metrics.csv |
    Where-Object { $_.is_best_val -eq 't' -and $_.feature_set -eq 'with_fe' } |
    Sort-Object test_dataset,approach |
    Format-Table test_dataset,approach,model,val_rmse,test_rmse,test_r2
```

Présenter A, les quatre spécialistes, et B, la forêt globale. La sélection minimise la RMSE de validation. En test sur FD004, B atteint 38,34 cycles contre 43,34 pour A. Sur FD003, les deux R² sont négatifs. Le bénéfice des variables temporelles dépend du jeu. Les [comparaisons complètes](12_integration_regression.md) permettent de répondre aux questions.

## 6:50 à 8:00 · Artefacts sauvegardés

```powershell
docker compose exec -T namenode hdfs dfs -ls /data/models/classification/w5_h30/final-20261212
docker compose exec -T namenode hdfs dfs -ls /data/models/regression/w5_h30/regression-save-20261212
docker compose exec -T namenode hdfs dfs -ls /data/models/classification/w5_h30/final-20261212/global
docker compose exec -T namenode hdfs dfs -cat /data/models/classification/w5_h30/final-20261212/global/verification.json
```

Montrer les cinq dossiers par tâche et les trois éléments du GBT global. Expliquer le rôle de `model/`, `manifest.json` et `verification.json`. Le rapport consigne une vérification antérieure après rechargement. Le GBT sauvegardé détecte 141 des 159 cas à risque, contre 142 dans l’archive. Le modèle de régression linéaire FD003 conserve aussi son prétraitement.

## 8:00 à 9:10 · Résultats dans PostgreSQL

```powershell
docker compose exec -T postgres psql -X -U maintenance_admin -d predictive_maintenance -c "SELECT split_part(experiment_id, ':', 3) AS approche, count(*) AS moteurs,
 sum(failure_risk_actual) AS risques, count(*) FILTER (WHERE failure_risk_actual=1 AND failure_risk_predicted=1) AS detectes
FROM classification_predictions WHERE experiment_id LIKE 'nasa-test-global-gbt-20261212:%' GROUP BY 1 ORDER BY 1;
SELECT dataset, approach, model_name, rmse, mae, r2 FROM regression_metrics
WHERE run_id='lot1_v1' AND is_best_val AND feature_engineering ORDER BY dataset, approach;"
```

Vérifier les 707 moteurs de chaque approche, les 159 risques et les 142 détections globales contre 140 spécialisées. Le second tableau restitue les huit scores de régression avec variables temporelles. Si nécessaire, montrer le [rapprochement des deux tâches](11_contrat_resultats_ml.md) préparé avant la vidéo. Les 1 414 correspondances couvrent deux approches sur les mêmes moteurs.

## 9:10 à 9:30 · Conclusion

Dans **Historique moteur**, choisir FD001, Test, moteur 1 et capteur 1. Montrer la première valeur (518,67) et les courbes prédictives. Les mesures sont lues dans HBase, les prédictions temporelles dans PostgreSQL.

Dans **Analyse de flotte**, choisir FD001, Test et Spécialisée. Afficher les résultats de référence puis lancer le lot Spark ML. Attendre les 100 prédictions et montrer **Retour aux résultats historiques**. Pour une vidéo sans nouveau calcul, présenter uniquement le bouton et les résultats historiques. Terminer sur l’unique page **Synthèse Big Data** de Power BI.
