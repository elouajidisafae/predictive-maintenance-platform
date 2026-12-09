# Accès Parquet et HBase

Les essais comparent la lecture d’un cycle et de l’historique d’un moteur sur le volume d’origine, ainsi que l’écriture et la lecture complète.

Les CSV reprennent les mesures affichées par Spark dans les journaux Windows, arrondies à deux décimales. Les chemins permettent de retrouver les exports d’origine dans HDFS.

| Jeu | Mesures | Résultats HDFS |
|---|---|---|
| FD001 | [FD001.csv](FD001.csv) | `hdfs://namenode:8020/data/benchmarks/access/fd001/50997bac834b4ae0b454fb199cedce6e/results` |
| FD002 | [FD002.csv](FD002.csv) | `hdfs://namenode:8020/data/benchmarks/access/fd002/73ccb27153e4492db902a4790b32bf33/results` |
| FD003 | [FD003.csv](FD003.csv) | `hdfs://namenode:8020/data/benchmarks/access/fd003/b5b1957419a849089e12f085b43694ea/results` |
| FD004 | [FD004.csv](FD004.csv) | `hdfs://namenode:8020/data/benchmarks/access/fd004/03ff956d5037402780dd872924af1b7e/results` |

## Médianes en millisecondes

| Jeu | Facteur | Lignes | Format | Écriture | Cycle | Historique | Lecture complète |
|---|---:|---:|---|---:|---:|---:|---:|
| FD001 | ×1 | 20631 | HBase | 1350,47 | 13,13 | 47,24 | 588,45 |
| FD001 | ×1 | 20631 | Parquet | 1029,12 | 338,75 | 177,25 | 577,67 |
| FD002 | ×1 | 53759 | HBase | 1074,22 | 6,07 | 17,53 | 758,41 |
| FD002 | ×1 | 53759 | Parquet | 1316,61 | 301,42 | 222,32 | 1774,77 |
| FD003 | ×1 | 24720 | HBase | 471,55 | 3,75 | 11,16 | 242,70 |
| FD003 | ×1 | 24720 | Parquet | 1296,77 | 266,45 | 263,58 | 909,17 |
| FD004 | ×1 | 61249 | HBase | 1077,70 | 3,99 | 14,08 | 1009,90 |
| FD004 | ×1 | 61249 | Parquet | 853,33 | 229,53 | 267,20 | 1413,12 |

HBase a obtenu les latences médianes les plus courtes pour les deux accès ciblés dans les essais de ce tableau. Les temps d’écriture varient selon le volume, le jeu et la répétition. Le protocole utilise Spark en mode local avec deux threads et un seul serveur de régions HBase.

[Protocole et commandes de reproduction](../../09_benchmark_acces.md)
