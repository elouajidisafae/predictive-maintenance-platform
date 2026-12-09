# Scalabilité selon le volume

Le résultat à archiver ici est `FD001.csv` pour les facteurs 1, 2 et 4. Le résultat attendu est de 18 mesures, soit trois répétitions par format et par volume.

| Facteur | Lignes | Nature des données |
|---|---:|---|
| 1 | 20 631 | Trajectoires FD001 d’origine |
| 2 | 41 262 | Trajectoires FD001 et une copie avec de nouveaux identifiants |
| 4 | 82 524 | Trajectoires FD001 et trois copies avec de nouveaux identifiants |

L’essai reste à exécuter. Pour l’évaluation, comparer les médianes à ressources constantes et expliquer quelles opérations ralentissent quand le volume augmente.

[Commandes, contrôles et export du CSV](../../09_benchmark_acces.md)
