# Stockage Avro, ORC et Parquet

Voici les médianes des trois répétitions sur les fichiers NASA. Les temps sont en millisecondes et les tailles en octets.

| Jeu | Format | Taille | Écriture | Lecture complète | SQL |
|---|---|---:|---:|---:|---:|
| FD001 | Avro | 1 743 595 | 302,096 | 362,748 | 451,637 |
| FD001 | ORC | 1 088 347 | 691,136 | 461,969 | 608,317 |
| FD001 | Parquet | 521 278 | 349,283 | 343,948 | 598,515 |
| FD002 | Avro | 5 222 617 | 666,461 | 346,916 | 428,318 |
| FD002 | ORC | 3 878 850 | 1 165,745 | 897,709 | 790,880 |
| FD002 | Parquet | 1 854 000 | 690,981 | 440,033 | 338,276 |
| FD003 | Avro | 2 114 243 | 426,930 | 511,201 | 575,802 |
| FD003 | ORC | 1 343 924 | 721,596 | 366,579 | 454,033 |
| FD003 | Parquet | 692 151 | 675,855 | 422,714 | 487,627 |
| FD004 | Avro | 5 968 068 | 909,718 | 600,813 | 796,584 |
| FD004 | ORC | 4 469 070 | 776,685 | 627,888 | 566,476 |
| FD004 | Parquet | 2 216 978 | 896,375 | 303,122 | 691,632 |

Parquet a occupé le moins d’espace sur les quatre sous-ensembles. Le format le plus rapide varie selon le jeu et l’opération. Sur FD004, ORC a obtenu les meilleurs temps médians d’écriture et de requête SQL. Parquet a obtenu la meilleure médiane en lecture complète.

Les CSV FD001 à FD003 ont été reconstitués à partir des neuf lignes de mesure de chaque journal PowerShell. Le CSV FD004 reprend les neuf mesures transmises depuis le poste Windows. Les identifiants disponibles ci-dessous permettent de retrouver les CSV produits par Spark sur le poste d’origine.

| Jeu | Mesures | Identifiant HDFS |
|---|---|---|
| FD001 | [FD001.csv](FD001.csv) | `e608d781d4034e4590d4c19b69ec6ee8` |
| FD002 | [FD002.csv](FD002.csv) | `90a917fed55b495b92aa374f5055c036` |
| FD003 | [FD003.csv](FD003.csv) | `3b7af1c2bfa849038f7712063f73afa8` |
| FD004 | [FD004.csv](FD004.csv) | Chemin affiché à la fin du benchmark |

Pour exporter un nouvel essai FD004 sans remplacer la référence, saisir l’identifiant du nouvel essai. Le compteur doit afficher 9.

```powershell
$id = Read-Host 'Identifiant HDFS FD004'
$destination = Join-Path $env:TEMP "stockage-FD004-$([guid]::NewGuid()).csv"
$csv = docker compose exec -T namenode hdfs dfs -cat "/data/benchmarks/cmapss/fd004/$id/results/part-*.csv"
if ($LASTEXITCODE -ne 0) { throw 'Lecture HDFS impossible' }
$csv | Set-Content -LiteralPath $destination -Encoding utf8
$destination
(Import-Csv -LiteralPath $destination).Count
```

[Protocole et commandes](../../07_benchmark_stockage.md)
