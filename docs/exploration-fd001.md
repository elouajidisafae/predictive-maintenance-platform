# Exploration de NASA C-MAPSS FD001

FD001 simule des trajectoires de moteurs d’avion sous une seule condition de fonctionnement, au niveau de la mer, avec un seul mode de dégradation, celui du compresseur haute pression (HPC). Les fichiers d’entraînement suivent chaque moteur jusqu’à la panne. Les trajectoires de test s’arrêtent avant la panne.

## Structure et résultats

Contrôles réalisés sous PowerShell sur les fichiers bruts de `data/raw/`, en ignorant les lignes vides des fichiers de trajectoires et en découpant chaque ligne sur les espaces.

| Fichier | Lignes | Colonnes | Moteurs |
| --- | ---: | ---: | ---: |
| `train_FD001.txt` | 20 631 | 26 | 100 |
| `test_FD001.txt` | 13 096 | 26 | 100 |
| `RUL_FD001.txt` | 100 | 1 | — |

Les 26 colonnes de chaque fichier de trajectoires sont l’identifiant du moteur, le numéro du cycle, trois réglages opérationnels et 21 mesures de capteurs. Chaque ligne représente un cycle pour un moteur.

## Contrôles de qualité

- **Entraînement et test.** Zéro anomalie de cycle dans chaque fichier. Les cycles commencent à 1 et se suivent sans saut ni doublon pour chaque moteur.
- **RUL de test.** Les 100 valeurs sont des entiers non négatifs. Le fichier RUL ne contient pas d’identifiant moteur. Selon la convention du jeu de données, la ligne 1 correspond au moteur de test 1, la ligne 2 au moteur 2, et ainsi de suite. Chaque valeur donne le nombre de cycles restants après le dernier cycle observé du moteur correspondant.

## Reproduire la validation

Depuis PowerShell, à la racine du dépôt :

```powershell
python .\scripts\data\validate_fd001.py --raw-dir .\data\raw
```

Le script vérifie les dimensions attendues, les identifiants moteur de 1 à 100, la continuité des cycles et les valeurs RUL. Il affiche un bilan et renvoie le code 1 à la première anomalie ou si un fichier est inaccessible.

## Tests du script pour le rapport

Le script a été exécuté en ligne de commande dans le cloud avec trois fichiers temporaires générés aux dimensions de FD001. Chaque scénario d’erreur a été vérifié en isolant une anomalie. Les assertions portaient sur le code de sortie et sur le message de diagnostic.

| Scénario | Résultat attendu | Résultat observé |
| --- | --- | --- |
| Fichiers conformes aux dimensions et à la structure de FD001 | Code 0 et confirmation de validation | Conforme |
| Premier cycle d’un moteur remplacé par 2 | Code 1 et diagnostic indiquant que le cycle 1 était attendu | Conforme |
| Ligne de trajectoire réduite à 2 colonnes | Code 1 et diagnostic indiquant que 26 colonnes étaient attendues | Conforme |
| Valeur RUL négative | Code 1 et diagnostic demandant un entier non négatif | Conforme |
| Fichier d’entraînement absent | Code 1 et diagnostic signalant le fichier manquant | Conforme |

Ces cinq essais sont des tests fonctionnels du script en ligne de commande. Les tests unitaires isolés des fonctions Python restent à formaliser. Les statistiques du tableau précédent proviennent des contrôles PowerShell sur les fichiers NASA, tandis que l’exécution du script Python sur ces fichiers reste à faire.

Les données brutes sont conservées localement dans `data/raw/`, ignoré par Git. Les CSV générés localement sont ignorés dans `data/staging/`.

## Conversion TXT vers CSV

Depuis PowerShell, à la racine du dépôt :

```powershell
python .\scripts\data\convert_fd001.py --raw-dir .\data\raw --output-dir .\data\staging
```

Le script valide les trois fichiers TXT avant de générer les CSV en UTF-8, avec une virgule comme séparateur et une ligne d’en-tête. Les fichiers contiennent respectivement 20 631 lignes de données pour `train_FD001.csv`, 13 096 pour `test_FD001.csv` et 100 pour `RUL_FD001.csv`. Les mesures conservent leur représentation d’origine. Le CSV RUL associe chaque valeur à son `engine_id`, de 1 à 100.

Le script remplace les CSV du même nom en cas de nouvelle exécution. Les fichiers TXT sont lus uniquement. Le chargement dans HDFS et Hive est une opération distincte.

## Chargement des CSV dans HDFS

Depuis PowerShell, à la racine du dépôt, après la conversion CSV et avec Docker Desktop ouvert :

```powershell
docker compose up -d --wait --wait-timeout 180 namenode datanode
.\scripts\data\upload_fd001.ps1
docker compose exec -T namenode hdfs dfs -ls -R /data/raw/cmapss/fd001
```

Le script compare l’empreinte SHA-256 de chaque CSV local à celle de sa copie dans le conteneur. Il retire ensuite l’en-tête de la copie temporaire, charge les lignes de données dans `/data/raw/cmapss/fd001` et vérifie leur empreinte après relecture dans HDFS. Les CSV de `data/staging/` conservent leurs en-têtes. Le résultat attendu est `FD001 HDFS upload completed.` et un CSV dans chacun des sous-dossiers `train/`, `test/` et `rul/`. Une relance remplace les fichiers du même nom dans ces sous-dossiers. Les fichiers éventuellement chargés auparavant à la racine de `fd001/` restent disponibles.

## Tables externes Hive et contrôle Spark SQL

Chaque table externe pointe vers le sous-dossier HDFS de son fichier. Les colonnes des cycles, des identifiants moteur et de la RUL sont des entiers. Les réglages et mesures sont de type `DOUBLE`.

Après le chargement, exécuter le SQL via HiveServer2 et lancer le contrôle Spark depuis PowerShell :

```powershell
docker compose up -d --wait --wait-timeout 300 hive-server
Get-Content -Raw .\sql\hive\create_fd001_tables.sql |
    docker compose exec -T hive-server beeline -u jdbc:hive2://localhost:10000/default -n hive -f /dev/stdin

docker compose run --build --rm spark /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1g /opt/project/spark/check_fd001_tables.py
```

Spark vérifie dans le metastore les tables `cmapss_raw.fd001_train`, `cmapss_raw.fd001_test` et `cmapss_raw.fd001_rul`. Le contrôle attend respectivement 20 631, 13 096 et 100 lignes de données ainsi que les identifiants moteur de 1 à 100 dans chaque table.

Validation cloud sur des données simulées aux dimensions de FD001. Beeline a créé les tables et lu un premier cycle. Spark a confirmé les trois nombres de lignes et les 100 identifiants dans chaque table.

Source NASA. [Turbofan Engine Degradation Simulation Data Set](https://www.nasa.gov/intelligent-systems-division/discovery-and-systems-health/pcoe/pcoe-data-set-repository/)
