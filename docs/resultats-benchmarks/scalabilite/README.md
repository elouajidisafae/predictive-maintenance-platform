# Scalabilité selon le volume

Les essais utilisent les volumes ×1, ×2 et ×4 à ressources constantes. Les copies reçoivent de nouveaux identifiants de moteur et conservent les cycles et mesures d’origine.

Les CSV reprennent les mesures affichées par Spark dans les journaux Windows, arrondies à deux décimales. Les chemins permettent de retrouver les exports d’origine dans HDFS.

| Jeu | Mesures | Résultats HDFS |
|---|---|---|
| FD001 | [FD001.csv](FD001.csv) | `hdfs://namenode:8020/data/benchmarks/access/fd001/dddcc343cbfa4787919956330a8867bd/results` |
| FD002 | [FD002.csv](FD002.csv) | `hdfs://namenode:8020/data/benchmarks/access/fd002/b2b60428a745493a9b1caeda4e90456b/results` |
| FD003 | [FD003.csv](FD003.csv) | `hdfs://namenode:8020/data/benchmarks/access/fd003/8ec49cc16c784ecc956fa2b234b82eff/results` |
| FD004 | [FD004.csv](FD004.csv) | `hdfs://namenode:8020/data/benchmarks/access/fd004/4e2efa28cd3e4ed087b326a59e583a9e/results` |

## Médianes en millisecondes

| Jeu | Facteur | Lignes | Format | Écriture | Cycle | Historique | Lecture complète |
|---|---:|---:|---|---:|---:|---:|---:|
| FD001 | ×1 | 20631 | HBase | 800,15 | 7,01 | 23,14 | 362,60 |
| FD001 | ×1 | 20631 | Parquet | 1207,81 | 233,02 | 191,25 | 626,38 |
| FD001 | ×2 | 41262 | HBase | 1669,09 | 8,29 | 25,26 | 546,79 |
| FD001 | ×2 | 41262 | Parquet | 774,52 | 162,15 | 137,59 | 1411,59 |
| FD001 | ×4 | 82524 | HBase | 2684,58 | 13,04 | 19,52 | 1251,50 |
| FD001 | ×4 | 82524 | Parquet | 1597,90 | 104,86 | 108,70 | 2045,57 |
| FD002 | ×1 | 53759 | HBase | 1495,38 | 4,58 | 12,40 | 518,06 |
| FD002 | ×1 | 53759 | Parquet | 921,17 | 200,48 | 163,83 | 1075,28 |
| FD002 | ×2 | 107518 | HBase | 2713,16 | 8,75 | 14,97 | 1225,73 |
| FD002 | ×2 | 107518 | Parquet | 1627,27 | 133,27 | 127,04 | 1943,64 |
| FD002 | ×4 | 215036 | HBase | 4581,77 | 3,77 | 13,49 | 2527,56 |
| FD002 | ×4 | 215036 | Parquet | 1875,72 | 181,29 | 236,95 | 4374,90 |
| FD003 | ×1 | 24720 | HBase | 455,53 | 3,45 | 13,05 | 229,89 |
| FD003 | ×1 | 24720 | Parquet | 1663,90 | 306,36 | 224,43 | 870,08 |
| FD003 | ×2 | 49440 | HBase | 883,36 | 3,97 | 11,57 | 482,89 |
| FD003 | ×2 | 49440 | Parquet | 831,31 | 159,57 | 110,54 | 997,85 |
| FD003 | ×4 | 98880 | HBase | 2402,23 | 5,13 | 17,02 | 1009,07 |
| FD003 | ×4 | 98880 | Parquet | 1146,70 | 138,51 | 139,19 | 2066,20 |
| FD004 | ×1 | 61249 | HBase | 1139,78 | 4,07 | 12,68 | 760,81 |
| FD004 | ×1 | 61249 | Parquet | 1392,74 | 287,16 | 221,43 | 1339,12 |
| FD004 | ×2 | 122498 | HBase | 2875,86 | 4,29 | 18,15 | 1281,80 |
| FD004 | ×2 | 122498 | Parquet | 1140,77 | 127,38 | 140,48 | 2797,66 |
| FD004 | ×4 | 244996 | HBase | 4886,19 | 3,64 | 11,79 | 2662,86 |
| FD004 | ×4 | 244996 | Parquet | 2371,63 | 143,06 | 163,44 | 4533,79 |

HBase a obtenu les latences médianes les plus courtes pour les deux accès ciblés dans les essais de ce tableau. Les temps d’écriture varient selon le volume, le jeu et la répétition. Le protocole utilise Spark en mode local avec deux threads et un seul serveur de régions HBase.

[Protocole et commandes de reproduction](../../09_benchmark_acces.md)
