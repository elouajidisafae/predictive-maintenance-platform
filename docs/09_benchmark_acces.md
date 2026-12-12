# Étape 9 — Accès Parquet et HBase et effet du volume

Pour exploiter les mesures existantes, utiliser [la synthèse des choix](resultats-benchmarks/README.md). La campagne d’accès et celle de scalabilité possèdent chacune leur propre facteur 1. Les conserver séparées. Les commandes Spark suivantes créent de nouveaux essais. Pour chaque autre jeu, remplacer `--dataset FD001` par `--dataset FD002`, puis FD003 et FD004 dans les deux commandes.

Après le [contrôle HBase et ZooKeeper](03_infrastructure.md#hbase-et-zookeeper), le job lit la table préparée `cmapss_prepared.fd001_train`. Les deux systèmes reçoivent les mêmes lignes. Parquet conserve les colonnes typées et HBase stocke le contenu de chaque ligne en JSON dans la cellule `d:row`. La clé HBase est composée du numéro de moteur et du cycle, complétés par des zéros pour permettre les recherches par intervalle.

Le job mesure l’écriture, la lecture d’un cycle précis, la lecture de l’historique d’un moteur et la lecture complète. Il compare toutes les valeurs relues à la source. Les écritures passent par Spark pour Parquet et par l’API REST en lots de 500 lignes pour HBase. Le temps HBase mesure la réponse du serveur à l’écriture, sans attendre une compaction. Les mesures comparent ces deux chemins applicatifs sur un poste à un nœud.

Depuis PowerShell, avec FD001 préparé :

```powershell
docker compose up -d --wait --wait-timeout 300 hive-metastore hbase
docker compose exec -T namenode hdfs dfs -mkdir -p /data/benchmarks/access
docker compose exec -T namenode hdfs dfs -chown spark /data/benchmarks/access
docker compose run --rm spark /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1g /opt/project/scripts/09_benchmark_acces/benchmark_hbase.py --dataset FD001 --factors 1 --repetitions 3
```

Après vérification des six mesures à volume d’origine, répéter l’essai avec des volumes multipliés par deux et par quatre :

```powershell
docker compose run --rm spark /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1g /opt/project/scripts/09_benchmark_acces/benchmark_hbase.py --dataset FD001 --factors 1 2 4 --repetitions 3
```

Le facteur 1 utilise les 20 631 lignes FD001. Les facteurs 2 et 4 utilisent 41 262 et 82 524 lignes. Chaque copie reçoit un nouvel identifiant de moteur et conserve ses cycles et ses mesures. L’historique interrogé garde ainsi la même longueur à chaque facteur. Le job alterne le premier format à chaque répétition et affiche les médianes par facteur et par format. Le CSV sous le chemin indiqué par `Benchmark results:` doit contenir 18 mesures. Les tables HBase temporaires sont supprimées après chaque répétition et les sorties Parquet restent dans le répertoire HDFS de l’essai.

Pour le rapport, noter les ressources Docker, les volumes et les médianes. Le test mesure l’évolution des latences avec le volume, avec les mêmes ressources. La préparation des lots rassemble les lignes dans le pilote Spark et s’adresse aux volumes de ce protocole.

## Exporter les CSV pour le rapport

Pour une nouvelle exécution, saisir le chemin complet affiché après `Benchmark results:`. Exporter dans un fichier temporaire distinct pour préserver les archives. Utiliser `acces` pour les six mesures du premier essai et `scalabilite` pour les dix-huit du second.

```powershell
$results = Read-Host 'Chemin HDFS du dossier results'
$campagne = 'acces'
$destination = Join-Path $env:TEMP "$campagne-$([guid]::NewGuid()).csv"
$csv = docker compose exec -T namenode hdfs dfs -cat "$results/part-*.csv"
if ($LASTEXITCODE -ne 0) { throw 'Lecture HDFS impossible' }
$csv | Set-Content -LiteralPath $destination -Encoding utf8
$destination
(Import-Csv -LiteralPath $destination).Count
```

Comparer les résultats aux archives [accès](resultats-benchmarks/acces/README.md) et [scalabilité](resultats-benchmarks/scalabilite/README.md) uniquement à protocole et volume comparables.
