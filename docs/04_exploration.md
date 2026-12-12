# Étape 4 — Exploration de NASA C-MAPSS, FD001 à FD004

Extraire les douze fichiers TXT NASA directement dans `data/raw/`. Les fichiers bruts sont exclus de Git. Pour contrôler les quatre jeux à la suite, utiliser cette boucle à la place des exemples individuels ci-dessous.

```powershell
foreach ($ds in 'FD001','FD002','FD003','FD004') {
    Get-Item "data/raw/train_$ds.txt","data/raw/test_$ds.txt","data/raw/RUL_$ds.txt" -ErrorAction Stop
    python .\scripts\04_exploration\validate_fd001.py --dataset $ds --raw-dir .\data\raw
    if ($LASTEXITCODE -ne 0) { throw "Validation interrompue pour $ds" }
}
```

La vérification des douze TXT locaux retrouve 160 359 observations d’entraînement, 104 897 observations de test et 707 valeurs de RUL de test. Une trajectoire de test comporte plusieurs lignes pour une seule valeur finale de RUL. Les numéros de moteur recommencent dans chaque jeu.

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
python .\scripts\04_exploration\validate_fd001.py --raw-dir .\data\raw
```

Le script vérifie les dimensions attendues, les identifiants moteur de 1 à 100, la continuité des cycles et les valeurs RUL. Il affiche un bilan et renvoie le code 1 à la première anomalie ou si un fichier est inaccessible.

## Tests du script pour le rapport

Le script a été exécuté en ligne de commande dans l’environnement de validation avec trois fichiers temporaires générés aux dimensions de FD001. Chaque scénario d’erreur a été vérifié en isolant une anomalie. Les assertions portaient sur le code de sortie et sur le message de diagnostic.

| Scénario | Résultat attendu | Résultat observé |
| --- | --- | --- |
| Fichiers conformes aux dimensions et à la structure de FD001 | Code 0 et confirmation de validation | Conforme |
| Premier cycle d’un moteur remplacé par 2 | Code 1 et diagnostic indiquant que le cycle 1 était attendu | Conforme |
| Ligne de trajectoire réduite à 2 colonnes | Code 1 et diagnostic indiquant que 26 colonnes étaient attendues | Conforme |
| Valeur RUL négative | Code 1 et diagnostic demandant un entier non négatif | Conforme |
| Fichier d’entraînement absent | Code 1 et diagnostic signalant le fichier manquant | Conforme |

Ces cinq essais sont des tests fonctionnels du script en ligne de commande. Les tests unitaires isolés des fonctions Python restent à formaliser. Les statistiques du tableau précédent proviennent des contrôles PowerShell sur les fichiers NASA, tandis que le script Python a ensuite validé ces fichiers sur Windows.

Les données brutes sont conservées localement dans `data/raw/`, ignoré par Git. La conversion et le chargement sont décrits dans [l’étape 5](05_ingestion.md).

Source NASA. [Turbofan Engine Degradation Simulation Data Set](https://www.nasa.gov/intelligent-systems-division/discovery-and-systems-health/pcoe/pcoe-data-set-repository/)

## Vérifier FD002, FD003 et FD004

Le même script accepte `--dataset FD002`, `--dataset FD003` et `--dataset FD004`. Pour chaque sous-ensemble, il vérifie les compteurs attendus, les identifiants et la continuité des cycles. Les lignes de `RUL_FD00x.txt` sont associées aux moteurs de test par leur position.

| Sous-ensemble | Lignes train | Moteurs train | Lignes test | Moteurs test et lignes RUL |
| --- | ---: | ---: | ---: | ---: |
| FD001 | 20 631 | 100 | 13 096 | 100 |
| FD002 | 53 759 | 260 | 33 991 | 259 |
| FD003 | 24 720 | 100 | 16 596 | 100 |
| FD004 | 61 249 | 249 | 41 214 | 248 |

Ces compteurs sont les références utilisées par le script. Pour FD004, vérifier le nombre de moteurs dans les fichiers eux-mêmes, car certains résumés du jeu de données inversent les deux compteurs. En cas d’écart sur l’archive utilisée, conserver le diagnostic et vérifier l’origine des fichiers.

```powershell
python .\scripts\04_exploration\validate_fd001.py --dataset FD002 --raw-dir .\data\raw
```

Répéter pour FD003 et FD004, puis suivre [l’ingestion](05_ingestion.md).
