# Étape 7 — Benchmark Avro, ORC et Parquet

Pour consulter les résultats existants, ouvrir les [médianes de stockage](resultats-benchmarks/stockage/README.md). Les commandes Spark ci-dessous produisent une nouvelle campagne. Elles sont facultatives pour le ML. Les neuf mesures de chaque jeu proviennent de trois répétitions par format.

Contrôle local des archives, sans Docker.

```powershell
Get-ChildItem docs/resultats-benchmarks/stockage -Filter '*.csv' | ForEach-Object {
    $_.Name
    Import-Csv -LiteralPath $_.FullName | Group-Object format | Select-Object Name,Count
}
```

Attendre trois groupes de trois par jeu. En cas de résultat incomplet, conserver l’identifiant HDFS de l’essai et vérifier les répétitions avant de calculer une médiane. L’identifiant historique FD004 manque dans la synthèse. Les neuf lignes archivées permettent néanmoins de retrouver ses médianes.

Le benchmark lit la table d’entraînement préparée du sous-ensemble choisi. Chaque format reçoit les mêmes lignes et le même schéma, avec une seule partition d’écriture et le codec Snappy. Le programme utilise Spark en mode local avec deux threads.

Depuis PowerShell, avec les tables préparées disponibles :

```powershell
docker compose up -d --wait --wait-timeout 300 hive-metastore
docker compose exec -T namenode hdfs dfs -mkdir -p /data/benchmarks/cmapss
docker compose exec -T namenode hdfs dfs -chown spark /data/benchmarks/cmapss
docker compose run --build --rm spark /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1g /opt/project/scripts/07_benchmark_stockage/benchmark_cmapss.py --dataset FD001 --repetitions 3
```

Le build récupère le module Avro correspondant à Spark 4.0.1 avec un contrôle SHA-256. Pour chaque format et chaque répétition, le script mesure les octets logiques dans HDFS, le temps d’écriture, le temps de lecture complète avec vérification d’une empreinte de lignes et le temps d’une requête SQL qui filtre les moteurs 1 à 10 puis calcule le nombre de cycles et le maximum du capteur 2 par moteur.

L’ordre des formats tourne entre les répétitions. La source est mise en cache avant la première mesure. Les lectures ne mettent pas les sorties en cache dans Spark et le cache du système n’est pas vidé entre les essais. Les résultats décrivent donc ce protocole sur un poste de développement. La lecture complète inclut le coût du calcul de l’empreinte. Chaque exécution conserve ses fichiers et un CSV de mesures dans un dossier HDFS unique annoncé par `Benchmark results:`. Les médianes sont affichées dans le terminal. Pour comparer FD002, FD003 et FD004, exécuter la même commande avec le sous-ensemble choisi après sa préparation.

Pour lire le CSV, remplacer le chemin ci-dessous par celui affiché après `Benchmark results:` et ajouter `/part-*.csv`.

```powershell
docker compose exec -T namenode hdfs dfs -cat '/data/benchmarks/cmapss/fd001/<identifiant>/results/part-*.csv'
```

## Validation du protocole

Le premier essai de validation a effectué trois répétitions sur des données simulées aux dimensions de FD001. Les neuf relectures ont retrouvé les 20 631 lignes et la requête SQL a retourné les mêmes résultats pour les trois formats. Les mesures issues de cet essai servent à vérifier le programme. Les comparaisons à présenter dans le rapport doivent provenir de l’exécution sur les fichiers NASA, avec les paramètres et le poste de mesure indiqués.

FD002, FD003 et FD004 ont ensuite passé le même test de validation, après validation, conversion, chargement HDFS et préparation en Parquet. Les quatre CSV de mesures ont été relus dans HDFS. Chacun contient neuf mesures, soit trois répétitions pour chacun des trois formats. Le module Avro a été fourni au job de validation avec le même JAR que celui spécifié dans le Dockerfile.

## Résultats sur le poste Windows

Les CSV et la synthèse des mesures sont dans le [dossier des résultats de stockage](resultats-benchmarks/stockage/README.md).
