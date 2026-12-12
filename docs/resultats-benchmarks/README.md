# Résultats des benchmarks Big Data

| Dossier | Contenu | État |
|---|---|---|
| [Stockage](stockage/README.md) | Avro, ORC et Parquet sur les données NASA | 36 mesures archivées pour FD001 à FD004. |
| [Accès](acces/README.md) | Parquet et HBase sur FD001 à FD004 au volume d’origine | 24 mesures archivées. |
| [Scalabilité](scalabilite/README.md) | Parquet et HBase sur trois volumes pour FD001 à FD004 | 72 mesures archivées. |

Les CSV contiennent les observations par répétition. Les tableaux du rapport présentent les médianes et indiquent le jeu, le volume, les ressources et le protocole employés.

## Justification des choix de stockage

Les 132 mesures des 12 CSV ont été regroupées par campagne, jeu, format et facteur. Chaque groupe contient les répétitions 1, 2 et 3. Les 44 lignes de médianes publiées correspondent aux valeurs centrales recalculées pour les quatre indicateurs de chaque groupe.

| Besoin | Résultat observé | Décision |
|---|---|---|
| Stockage des tables préparées | Parquet occupe le moins d’octets sur les quatre jeux. Sur FD004, 2 216 978 octets contre 4 469 070 en ORC et 5 968 068 en Avro. | Conserver Parquet sur HDFS pour les tables Spark et Hive. |
| Lecture et calcul batch | Sur FD004, Parquet lit le jeu en 303,122 ms. ORC termine la requête SQL en 566,476 ms contre 691,632 ms pour Parquet. | Privilégier la compacité et la réutilisation des tables existantes. Le classement dépend de la requête. |
| Accès par clé | Sur les quatre jeux, HBase est plus rapide pour un cycle et pour un historique. Sur FD001, le cycle prend 13,13 ms contre 338,75 ms avec Parquet. | Garder HBase pour l’étude des accès ciblés. Le pipeline ML lit les tables Parquet. |
| Effet du volume | Sur FD004 ×4, 244 996 lignes, l’écriture prend 2 371,63 ms avec Parquet contre 4 886,19 ms avec HBase. La lecture complète prend respectivement 4 533,79 et 2 662,86 ms. | Distinguer le coût de chargement du temps de consultation. |

Ces essais à ressources fixes comparent deux chemins d’accès différents, Spark et HBase REST. Les copies de trajectoires augmentent le volume sans ajouter de nouveaux profils de dégradation. Trois répétitions sur un poste unique ne permettent pas de prédire le comportement d’un cluster à plusieurs nœuds.

Hive fournit le catalogue SQL des fichiers HDFS. PostgreSQL sert à restituer les résultats ML sélectionnés. Ces rôles découlent du [contrat ML](../11_contrat_resultats_ml.md). Les campagnes ne mesurent pas les performances de PostgreSQL. Les CSV gardent le détail nécessaire au contrôle des médianes.

### Contrôle local des répétitions

```powershell
foreach ($campagne in 'stockage','acces','scalabilite') {
    $files = Get-ChildItem "docs/resultats-benchmarks/$campagne" -Filter '*.csv'
    $total = 0
    foreach ($file in $files) {
        $rows = Import-Csv -LiteralPath $file.FullName
        $total += $rows.Count
        $keys = if ($campagne -eq 'stockage') { 'format' } else { 'factor','format' }
        foreach ($g in ($rows | Group-Object -Property $keys)) {
            if (($g.Group.repetition | Sort-Object) -join ',' -ne '1,2,3') { throw $file.FullName }
        }
    }
    "$campagne  $($files.Count) fichiers  $total mesures"
}
```
