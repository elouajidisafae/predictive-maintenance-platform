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

Parquet a occupé le moins d’espace dans les trois journaux examinés. Le format le plus rapide varie selon le jeu et l’opération. L’exécution de FD004 a été confirmée sur le poste Windows. Ses mesures sont à compléter à partir du CSV de ce poste.

Les CSV FD001 à FD003 ont été reconstitués à partir des neuf lignes de mesure de chaque journal PowerShell. Les identifiants ci-dessous permettent de retrouver les CSV produits par Spark sur le poste d’origine.

| Jeu | Mesures | Identifiant HDFS |
|---|---|---|
| FD001 | [FD001.csv](FD001.csv) | `e608d781d4034e4590d4c19b69ec6ee8` |
| FD002 | [FD002.csv](FD002.csv) | `90a917fed55b495b92aa374f5055c036` |
| FD003 | [FD003.csv](FD003.csv) | `3b7af1c2bfa849038f7712063f73afa8` |
| FD004 | Export Windows à récupérer | Chemin affiché à la fin du benchmark |

Pour récupérer FD004, remplace `<identifiant>` par celui de l’essai FD004. Le compteur doit afficher 9.

```powershell
$results = '/data/benchmarks/cmapss/fd004/<identifiant>/results'
docker compose exec -T namenode hdfs dfs -cat "$results/part-*.csv" |
    Set-Content -LiteralPath .\docs\resultats-benchmarks\stockage\FD004.csv -Encoding utf8
(Import-Csv -LiteralPath .\docs\resultats-benchmarks\stockage\FD004.csv).Count
```

[Protocole et commandes](../../07_benchmark_stockage.md)
