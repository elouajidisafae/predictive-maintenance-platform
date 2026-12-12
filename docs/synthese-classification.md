# Maintenance prédictive des moteurs NASA C-MAPSS
## Classification du risque de panne à 30 cycles

**Module Big Data · Synthèse technique au 12 décembre 2026 · Spark ML 4.0.1**

Sur les **707 moteurs du test NASA**, 159 se trouvent à 30 cycles ou moins de la panne. Le **GBT global historique** en détecte **142**, contre **140** pour les quatre spécialistes réunis. Il produit aussi trois fausses alertes de moins. Le GBT réentraîné pour la sauvegarde détecte **141** cas. Les chiffres du comparatif historique restent ceux publiés dans PostgreSQL.

| Résultat à présenter | Population observée | Rappel du GBT global | Usage |
|---|---|---:|---|
| Validation | 31 735 cycles de 142 moteurs réservés | 85,14 % | Choisir le modèle et son seuil |
| Test NASA historique | Dernier cycle de 707 moteurs | 89,31 % | Comparer les configurations figées |
| Contrôle après sauvegarde | Les mêmes 707 moteurs de test | 88,68 % | Mesurer les écarts après réentraînement et rechargement |

Les métriques sont arrondies pour la lecture. Les agrégats de test proviennent de la somme des matrices de confusion, sans moyenne simple des pourcentages par jeu. L’état du stockage reprend les contrôles déjà exécutés sur le poste.

## 1. Quelle alerte produire ?

À chaque cycle observé, le classifieur estime si la durée de vie restante réelle, ou **RUL**, est inférieure ou égale à 30 cycles. La cible binaire s’appelle `failure_risk`.

| RUL réelle | Classe | Interprétation |
|---|---:|---|
| 0 à 30 cycles inclus | 1 | Moteur à risque à l’horizon choisi |
| Plus de 30 cycles | 0 | Moteur hors de cet horizon |

**Pourquoi 30 cycles ?** Cet horizon paramétrable définit une période d’anticipation commune aux quatre jeux. Il permet de simuler une alerte avant la panne et de comparer tous les modèles sur la même question. Le projet n’a ni comparé plusieurs horizons ni établi un délai industriel optimal. Un cycle ne correspond pas ici à une durée fixe en heures.

Trois nombres jouent des rôles différents dans le GBT global. Les **5 cycles** décrivent le passé du moteur, les **30 cycles** définissent la cible et **0,35** est le seuil de décision appris par comparaison sur validation. Une probabilité strictement supérieure à 0,35 déclenche l’alerte. À égalité, la classe prédite vaut 0.

La priorité est le **rappel**, part des cas à risque détectés. Un faux négatif (FN) est un risque manqué. Un faux positif (FP) est une fausse alerte. La précision mesure la part des alertes justifiées et le F1 combine précision et rappel.

## 2. Données et prévention des fuites

Les tables préparées en Parquet alimentent les huit tables Hive de `cmapss_features`, avec une table d’entraînement et une de test par jeu. Le suffixe `w5_h30` identifie la fenêtre et l’horizon.

| Jeu | Moteurs apprentissage / validation | Cycles apprentissage | Cycles validation | Moteurs test |
|---|---:|---:|---:|---:|
| FD001 | 80 / 20 | 16 342 | 4 289 | 100 |
| FD002 | 208 / 52 | 43 459 | 10 300 | 259 |
| FD003 | 80 / 20 | 19 938 | 4 782 | 100 |
| FD004 | 199 / 50 | 48 885 | 12 364 | 248 |
| **Total** | **567 / 142** | **128 624** | **31 735** | **707** |

**Construction des entrées.** Les 24 mesures brutes comprennent 3 réglages opérationnels et 21 capteurs. Pour chaque capteur, Spark calcule la moyenne, le minimum, le maximum, l’écart-type, l’étendue, la pente en fonction du cycle et la variation depuis le cycle précédent. Les 147 variables dérivées portent le vecteur à **171 entrées**. Les tables comportent 175 colonnes avec les quatre champs exclus du vecteur. Aucun étage commun de standardisation explicite n’est ajouté.

**Contrôles contre les fuites**

- La fenêtre utilise le cycle courant et au plus quatre cycles antérieurs du même moteur. Au démarrage, elle utilise l’historique disponible. Les écarts-types, pentes et variations indéfinis sont remplacés par zéro.
- Sur les trajectoires complètes, la RUL vaut le dernier cycle du moteur moins le cycle courant. Cette information future sert uniquement à construire la cible. Le vecteur exclut `engine_id`, `cycle`, `rul` et `failure_risk`.
- La séparation se fait par moteur, avec la graine 42 et environ 20 % des moteurs réservés à la validation. Le script vérifie que les deux groupes sont disjoints. Des empreintes SHA-256 contrôlent les partitions et les entrées.
- Pour le test, les variables sont calculées avant de retenir le dernier cycle observé. La RUL fournie par NASA sert ensuite à établir la classe réelle. Les seuils et hyperparamètres sont figés avant cette évaluation.

Sources — [Construction des variables](../scripts/10_feature_engineering/build_features.py) · [Effectifs et empreintes](../data/classification/04_validation_globale/global-validation/splits.csv) · [Contrôle des entrées](../scripts/11_classification/check_feature_parity.py)

## 3. Entraînement initial et apport de l’historique

Quatre algorithmes Spark ML ont été comparés au seuil de 0,50. Les variantes brute et temporelle conservent les mêmes moteurs, la même cible et les mêmes réglages initiaux.

| Algorithme | Configuration initiale | Intérêt de la comparaison |
|---|---|---|
| Régression logistique, classifieur binaire | 100 itérations maximum, régularisation nulle | Référence linéaire |
| Arbre de décision | Profondeur 5, minimum 1 observation par nœud | Règles de séparation non linéaires |
| Forêt aléatoire | 20 arbres, profondeur 5, sélection de variables automatique | Agrégation de plusieurs arbres |
| Arbres boostés par gradient (GBT) | 20 itérations, profondeur 5, pas 0,1 | Corrections successives des erreurs |

**32 essais** ont formé 16 comparaisons appariées, soit 4 jeux × 4 algorithmes × 2 variantes. Le [contexte de reprise](PROJECT_CONTEXT.md) rapporte une hausse du F1 dans **15 comparaisons sur 16** avec les 171 entrées. Cette régularité a motivé leur conservation. Les CSV détaillés des 32 essais initiaux ne figurent pas dans les archives examinées. Le gain moyen et l’identité de l’exception ne sont donc pas chiffrés ici. Les références de la section suivante utilisent déjà les variables temporelles.

Sources — [Entraînement initial](../scripts/11_classification/train_classifier.py) · [Protocole expérimental](11_classification.md)

## 4. Optimisation des hyperparamètres spécialisés

Sur chaque jeu, les quatre algorithmes sont évalués sur la même validation à **seuil fixe de 0,50**. La référence initiale compte une seule fois, même lorsqu’elle appartient à la grille.

| Algorithme | Configurations explorées | Par jeu | Total |
|---|---|---:|---:|
| Logistique | 100 itérations. Couples `(regParam, elasticNetParam)` : `(0,0)`, `(0.01,0)`, `(0.01,0.5)`, `(0.1,0)`, `(0.1,0.5)`, `(0.1,1)` | 6 | 24 |
| Arbre | Profondeur 5 ou 10 × minimum 1 ou 5 observations par nœud | 4 | 16 |
| Forêt | 50 ou 100 arbres × profondeur 5 ou 10 avec `sqrt`, plus la référence à 20 arbres | 5 | 20 |
| GBT | 20 ou 50 itérations × profondeur 3 ou 5 × pas 0,05 ou 0,1 | 8 | 32 |
| **Total** | | **23** | **92** |

**Règle de sélection.** Pour chaque couple jeu–algorithme, conserver les essais qui perdent au plus 5 points de précision et 2 points de F1 face à leur propre référence. Maximiser ensuite le rappel, puis le F1 et enfin la précision. Ces limites évitent de gagner du rappel au prix d’une multiplication incontrôlée des alertes.

### Rappel de validation avant → après optimisation, en %

| Jeu | Logistique | Arbre | Forêt | GBT |
|---|---:|---:|---:|---:|
| FD001 | 84,68 → 84,68 | 78,71 → 78,71 | 81,13 → 83,23 | 81,77 → 83,39 |
| FD002 | 78,23 → 78,23 | 77,17 → 77,85 | 56,08 → 74,94 | 77,42 → 78,41 |
| FD003 | 80,16 → 80,16 | 77,90 → 77,90 | 74,19 → 77,90 | 75,48 → 77,90 |
| FD004 | 81,10 → 81,10 | 73,29 → 73,68 | 58,58 → 77,16 | 79,16 → 81,55 |

La forêt gagne le plus sur FD002, où les FN tombent de 708 à 404 et le F1 passe de 70,35 % à 82,26 %. Sur FD004, ses FN passent de 642 à 354. La logistique conserve sa configuration initiale sur les quatre jeux.

Sources — [Grilles et sélection](../scripts/11_classification/tune_classifiers.py) · [FD001](../data/classification/02_hyperparametres/FD001-20261212-003217/comparison.csv) · [FD002](../data/classification/02_hyperparametres/FD002-20261212-001527/comparison.csv) · [FD003](../data/classification/02_hyperparametres/FD003-20261212-001527/comparison.csv) · [FD004](../data/classification/02_hyperparametres/FD004-20261212-001527/comparison.csv)

## 5. Optimisation des seuils de décision

Avec les hyperparamètres figés, chaque algorithme a été réentraîné une fois par jeu. Les mêmes probabilités de validation ont servi pour **17 seuils de 0,10 à 0,90 par pas de 0,05**, soit **16 entraînements et 272 évaluations**. Les contraintes de précision et de F1 sont réappliquées face au seuil 0,50 de cette exécution. En cas d’égalité complète des scores, le script privilégie le seuil le plus proche de 0,50, puis le plus élevé.

### Effet du seuil pour les quatre spécialistes finalement retenus

| Jeu | Seuil initial → retenu | Rappel (%) | FN | FP | Précision (%) | F1 (%) |
|---|---:|---:|---:|---:|---:|---:|
| FD001 | 0,50 → 0,35 | 83,39 → 89,03 | 103 → 68 | 105 → 150 | 83,12 → 78,63 | 83,25 → 83,51 |
| FD002 | 0,50 → 0,10 | 77,85 → 85,86 | 357 → 228 | 260 → 393 | 82,84 → 77,88 | 80,27 → 81,68 |
| FD003 | 0,50 → 0,25 | 77,90 → 85,97 | 137 → 87 | 36 → 72 | 93,06 → 88,10 | 84,81 → 87,02 |
| FD004 | 0,50 → 0,35 | 81,16 → 87,81 | 292 → 189 | 193 → 304 | 86,70 → 81,74 | 83,84 → 84,67 |

Sur les cycles de validation de ces quatre spécialistes, le réglage évite **317 faux négatifs** (889 → 572) avec **325 fausses alertes supplémentaires** (594 → 919). Il s’agit de cycles, plusieurs pouvant appartenir au même moteur. Pour FD004, le nouveau calcul à 0,50 donne 292 FN contre 293 lors de la recherche d’hyperparamètres. La comparaison des seuils conserve sa propre référence.

Sources — [Recherche des seuils](../scripts/11_classification/tune_thresholds.py) · [Comparatif avant/après](../data/classification/03_seuils/thresholds-20261212-094750/threshold-comparison.csv)

## 6. Modèles spécialisés retenus

Après réglage du seuil par algorithme, le spécialiste retenu sur chaque jeu présente le meilleur rappel de validation des quatre candidats. Les contraintes des sections 4 et 5 s’appliquent à chaque algorithme face à sa référence, et non entre algorithmes.

| Jeu | Modèle et paramètres figés | Seuil | Motif du choix sur validation |
|---|---|---:|---|
| FD001 | GBT, profondeur 3, 20 itérations, pas 0,1 | 0,35 | Rappel de 89,03 % contre 88,06 % pour la logistique |
| FD002 | Arbre, profondeur 10, minimum 5 observations par nœud | 0,10 | 228 FN contre 251 pour la logistique, avec davantage de FP |
| FD003 | GBT, profondeur 3, 20 itérations, pas 0,05 | 0,25 | 87 FN contre 97 pour la logistique, malgré un F1 inférieur |
| FD004 | Logistique, 100 itérations maximum, `regParam=0`, `elasticNetParam=0` | 0,35 | Rappel de 87,81 % contre 85,68 % pour le GBT |

Une fois le choix arrêté, chaque spécialiste est ajusté sur toutes les trajectoires d’entraînement de son jeu. Les moteurs du test NASA restent exclus de cet ajustement.

## 7. Un modèle global pour les quatre jeux

Une première logistique globale au seuil 0,35 a fourni un point de comparaison historique. Pour comparer les quatre familles à coût limité, le projet a ensuite repris **une configuration présélectionnée sur FD002 par algorithme**. Le choix de FD002 limite la recherche et ne démontre pas que ses paramètres sont optimaux pour l’ensemble.

Le découpage par moteur précède l’union des partitions. La clé logique est `(dataset, engine_id)`, car les identifiants se répètent entre jeux. Le dataset sert à ventiler les scores et reste hors du vecteur. Les quatre modèles utilisent les mêmes 128 624 cycles d’apprentissage et 31 735 cycles de validation.

**4 entraînements × 4 seuils** (0,25, 0,35, 0,40 et 0,50) donnent 16 évaluations globales. Les scores à 0,50 et au seuil retenu sont aussi déclinés par jeu, soit 32 lignes complémentaires.

| Finaliste global sur validation | Seuil | Rappel | Précision | F1 | FN |
|---|---:|---:|---:|---:|---:|
| **GBT** | **0,35** | **85,14 %** | **84,62 %** | **84,88 %** | **654** |
| Forêt, 50 arbres, profondeur 10, `sqrt` | 0,40 | 82,55 % | 87,19 % | 84,81 % | 768 |
| Logistique, 100 itérations, régularisation nulle | 0,40 | 82,42 % | 84,31 % | 83,35 % | 774 |
| Arbre, profondeur 10, minimum 5 observations | 0,25 | 81,08 % | 81,84 % | 81,46 % | 833 |

**Choix final : GBT, profondeur 5, 50 itérations, pas 0,1, seuil 0,35.** Le classement utilise le rappel sur tous les cycles réunis. Le GBT manque 114 cycles positifs de moins que la forêt. Son rappel moyen à poids égal entre jeux est de 85,15 %.

Pourquoi écarter 0,25 malgré son rappel de 88,78 % ? Sa précision tombe à 80,81 %, contre 88,65 % à 0,50, soit une perte supérieure aux 5 points autorisés. À 0,35, le GBT respecte les contraintes et réduit les FN de 887 à 654. Le gagnant est ensuite ajusté sur les **160 359 cycles** disponibles.

Sources — [Protocole global](../scripts/11_classification/tune_global_classifier.py) · [Seuils globaux](../data/classification/04_validation_globale/global-validation/threshold-trials.csv) · [Finalistes](../data/classification/04_validation_globale/global-validation/finalists.csv) · [Configuration retenue](../data/classification/04_validation_globale/global-validation/selected-model.json)

## 8. Évaluation finale historique sur le test NASA

L’unité d’évaluation change. Chaque moteur fournit **une seule prédiction**, à son dernier cycle observé. Sur 707 moteurs, 159 sont à risque et 548 sont hors horizon. Prédire systématiquement la classe 0 donnerait 77,51 % d’exactitude et manquerait les 159 risques. Cela explique l’importance du rappel.

### Résultats agrégés sur les 707 moteurs

| Approche historique | Détectés / 159 | FN | FP | Exactitude | Précision | Rappel | F1 |
|---|---:|---:|---:|---:|---:|---:|---:|
| Logistique globale initiale, seuil 0,35 | 134 | 25 | 24 | 93,07 % | 84,81 % | 84,28 % | 84,54 % |
| Quatre spécialistes réunis | 140 | 19 | 30 | 93,07 % | 82,35 % | 88,05 % | 85,11 % |
| **GBT global historique** | **142** | **17** | **27** | **93,78 %** | **84,02 %** | **89,31 %** | **86,59 %** |

Les spécialistes communs aux deux comparatifs historiques sont comptés une seule fois. La logistique globale initiale à 0,35 est distincte de la candidate à 0,40 de la section 7. Seul le gagnant de la seconde comparaison globale est passé au test final de cette phase.

### Résultats historiques par jeu

| Jeu | Périmètre | Détectés / à risque | FN | FP | Exactitude | Précision | Rappel | F1 | ROC AUC |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| FD001 | GBT spécialisé | 19/25 | 6 | 1 | 93,00 % | 95,00 % | 76,00 % | 84,44 % | 0,979 |
| FD001 | GBT global | 19/25 | 6 | 2 | 92,00 % | 90,48 % | 76,00 % | 82,61 % | 0,980 |
| FD002 | Arbre spécialisé | 57/61 | 4 | 17 | 91,89 % | 77,03 % | 93,44 % | 84,44 % | 0,536 |
| FD002 | GBT global | 58/61 | 3 | 10 | 94,98 % | 85,29 % | 95,08 % | 89,92 % | 0,988 |
| FD003 | GBT spécialisé | 18/20 | 2 | 2 | 96,00 % | 90,00 % | 90,00 % | 90,00 % | 0,985 |
| FD003 | GBT global | 18/20 | 2 | 2 | 96,00 % | 90,00 % | 90,00 % | 90,00 % | 0,990 |
| FD004 | Logistique spécialisée | 46/53 | 7 | 10 | 93,15 % | 82,14 % | 86,79 % | 84,40 % | 0,977 |
| FD004 | GBT global | 47/53 | 6 | 13 | 92,34 % | 78,33 % | 88,68 % | 83,19 % | 0,983 |

Le GBT global détecte un risque supplémentaire sur FD002 et un sur FD004. Sur FD004, ce gain coûte trois fausses alertes. Les spécialistes gardent le meilleur F1 sur FD001 et FD004. Sur FD003, les matrices sont identiques mais les AUC diffèrent.

**Point de vigilance sur l’AUC.** Le script Spark calcule la ROC AUC avec `rawPrediction`, tandis que les alertes reposent sur `probability[1]`. La valeur de 0,536 pour l’arbre FD002 est bien la valeur archivée. Elle doit être interprétée avec cette distinction de score. Aucune AUC globale n’est déduite d’une moyenne des quatre AUC.

Sources — [Évaluation finale](../scripts/11_classification/evaluate_final.py) · [Premier comparatif](../data/classification/05_evaluations_finales/test-final/comparison.csv) · [Comparatif historique de référence](../data/classification/05_evaluations_finales/global-test-final/comparison.csv)

## 9. Sauvegarde et contrôle des modèles réentraînés

Les archives initiales conservaient les configurations et les résultats. Pour disposer des paramètres appris, cinq ajustements finaux ont été réalisés avec les mêmes choix, sans relancer la recherche. Les quatre empreintes d’entraînement ont été vérifiées avant ajustement.

```text
/data/models/classification/w5_h30/final-20261212/
├── fd001/
├── fd002/
├── fd003/
├── fd004/
└── global/
    ├── model/             Modèle Spark ML natif
    ├── manifest.json      Entrées, paramètres et provenance
    └── verification.json  Écarts avec les CSV et durée de prédiction
```

Les cinq dossiers ont la même structure interne. Le manifeste conserve les 171 variables dans l’ordre, le seuil strict, l’algorithme, les hyperparamètres, la graine, la fenêtre, l’horizon, les tables sources, les références des empreintes, la version Spark, le HEAD Git de départ et l’heure d’entraînement. Le script local de sauvegarde n’était pas commité. Au rechargement, il faut reconstruire le vecteur dans cet ordre et réappliquer le seuil métier.

| Modèle sauvegardé | Entraînement (s) | Prédiction (s) | Classes différentes de l’historique | Risques détectés, historique → sauvegarde |
|---|---:|---:|---:|---:|
| FD001 | 17,54 | 1,04 | 0/100 | 19 → 19 |
| FD002 | 7,34 | 0,40 | 14/259 | 57 → 58 |
| FD003 | 7,16 | 1,12 | 2/100 | 18 → 17 |
| FD004 | 12,39 | 0,24 | 0/248 | 46 → 46 |
| GBT global | 105,67 | 2,57 | 16/707 | 142 → 141 |

Le temps de prédiction couvre la collecte des classes et probabilités sur vecteurs préparés, hors calcul des métriques. La durée globale additionne les quatre jeux. Ces mesures décrivent l’environnement local.

**Ce que démontre le rechargement.** Les rapports de contrôle sont stables entre lectures, avec une tolérance de 10⁻¹² pour l’arrondi de l’AUC. En revanche, les modèles réentraînés ne reproduisent pas exactement les archives. Les spécialistes détectent toujours 140 risques, mais 16 décisions changent. Le GBT global change 5, 7, 1 et 3 décisions respectivement sur FD001 à FD004. Son rappel passe à 88,68 %. Sur l’arbre FD002, l’écart maximal de probabilité atteint 0,9144.

La cause des écarts historiques reste indéterminée. Les empreintes des valeurs triées ne renseignent pas sur le partitionnement physique. L’arrondi de l’AUC entre relectures n’explique pas les changements de classe. Aucun seuil n’a été modifié après consultation du test.

Sources — [Sauvegarde et vérification](../scripts/11_classification/save_final_models.py) · [Journal des contrôles](11_classification.md#sauvegarde-des-cinq-modèles-finaux-sur-hdfs)

## 10. Où sont stockés les résultats ?

| Support | Rôle et justification | État au dernier contrôle |
|---|---|---|
| [CSV et JSON](../data/classification/) | Conserver les essais, partitions, choix et prédictions pour retracer les décisions sans relancer Spark | Archives spécialisées, globales et deux tests finaux |
| HDFS | Stocker les données distribuées et les modèles natifs. Parquet limite le volume des tables analytiques et se lit directement avec Spark | 8 tables de variables et 5 modèles rechargeables |
| Hive | Donner un accès SQL aux résultats Parquet sur HDFS et regrouper l’historique des expériences | 4 tables alimentées dans `cmapss_ml_classification` |
| PostgreSQL | Servir un comparatif clairement identifié à FastAPI et Power BI avec des clés primaires | 2 tables de classification alimentées dans `predictive_maintenance` |

Le [benchmark de stockage](resultats-benchmarks/stockage/README.md) mesure la plus petite taille médiane pour Parquet sur les quatre jeux. Les temps varient selon l’opération. Les modèles utilisent le format natif Spark ML.

| Table Hive | Lignes | Contenu | Table PostgreSQL | Lignes |
|---|---:|---|---|---:|
| `model_metrics` | 16 | 8 scores par comparatif historique | `classification_metrics` | 8 |
| `model_predictions` | 2 828 | 1 414 prédictions par comparatif | `classification_predictions` | 1 414 |
| `model_tuning` | 412 | 92 essais + 272 seuils + 16 scores globaux + 32 détails par jeu | `classification_tuning` | 412 |
| `model_benchmarks` | 113 | 92 chronométrages + 16 entraînements de seuils + 5 sauvegardes | `classification_benchmarks` | 113 |

Les 113 chronométrages correspondent aux deux publications vérifiées de 108 puis 5 lignes. Une évaluation de seuil n’est pas un nouvel entraînement. Les durées manquantes des tests historiques restent NULL.

**Identifiants à conserver dans les graphiques**

- `nasa-test-final-20261212` — spécialistes et première logistique globale.
- `nasa-test-global-gbt-20261212` — spécialistes et GBT global historique. Seul comparatif exporté vers PostgreSQL.
- `model-save:final-20261212:…` — chronométrages des cinq nouveaux ajustements. Les écarts restent consignés dans HDFS.

Les deux premiers comparatifs réutilisent les mêmes spécialistes. Filtrer par expérience évite de les compter deux fois. Le suffixe `global` ou `specialized` distingue deux GBT sur un même jeu. Dans PostgreSQL, les 1 414 lignes correspondent à 707 moteurs évalués deux fois. Les contrôles ont confirmé l’égalité de toutes les colonnes avec Hive, aucune clé dupliquée, aucune prédiction orpheline et zéro ajout à la relance.

Sources — [Contrat et contrôles SQL](11_contrat_resultats_ml.md) · [Import des essais](../scripts/11_classification/publish_experiments_to_hive.py) · [Import des tests](../scripts/11_classification/publish_final_to_hive.py) · [Export JDBC](../scripts/11_classification/export_classification_to_postgres.py)

## 11. Architecture du pipeline de classification

Les flèches pleines représentent les traitements réalisés. Les pointillés indiquent les intégrations ML restant à réaliser.

```mermaid
flowchart TD
    A["HDFS et Hive · cmapss_prepared<br/>train, test et RUL NASA"] --> B["Spark SQL · variables causales et cible"]
    B --> C["cmapss_features · Parquet w5_h30"]
    C -->|Trajectoires complètes| D["Séparation par moteur"]
    D --> E["Spark ML · comparaison, hyperparamètres et seuils"]
    E --> F["Configurations figées"]
    F --> G["Ajustement final sur toutes les trajectoires train"]
    G --> H["Test NASA historique"]
    C -->|Dernier cycle observé| H
    E --> I["CSV de validation"]
    H --> J["CSV des deux comparatifs historiques"]
    I --> K["Hive · model_tuning et model_benchmarks"]
    J --> L["Hive · model_metrics et model_predictions"]
    F --> M["Cinq nouveaux ajustements pour sauvegarde"]
    C --> M
    M --> N["HDFS · modèles et manifestes"]
    N --> O["Rechargement et vérification"]
    J --> O
    O -->|Cinq durées uniquement| K
    L -->|Spark JDBC · historique GBT| P["PostgreSQL · 8 métriques et 1 414 prédictions"]
    P -.-> Q["FastAPI · résultats ML"]
    Q -.-> R["React · comparaison et risque moteur"]
    P -.-> S["Power BI · reporting ML"]
```

Le [lecteur FastAPI actuel](../apps/api/app/model_results.py) attend des métriques dans un CSV local. Le [comparateur React](../apps/web/src/model-comparator.tsx) existe déjà. La synthèse Big Data Power BI existante couvre les benchmarks de stockage. L’export PostgreSQL constitue le dernier maillon ML vérifié à ce jour.

## 12. Bilan et trame pour l’oral

**Conclusion.** Un modèle commun aux quatre jeux obtient le meilleur rappel historique parmi les approches testées. Il détecte deux risques supplémentaires et produit trois fausses alertes de moins que les spécialistes réunis. L’avantage varie selon le jeu et reste modeste. Le choix du GBT reposait déjà sur la validation avant l’observation de ces résultats.

**Limites à annoncer.** Une seule séparation par moteur, une recherche globale réduite et un horizon fixé à 30 cycles limitent la portée des conclusions. La validation pondère chaque cycle, donc davantage les longues trajectoires. Le test donne le même poids à chaque moteur. Les écarts après réentraînement imposent d’identifier la version dont on présente les performances.

**Travail restant.** Connecter FastAPI à PostgreSQL, afficher le périmètre et la provenance dans React, intégrer les indicateurs ML dans Power BI et examiner les écarts de reproductibilité avant d’attribuer des performances à un modèle destiné à l’inférence.

### Séquence de démonstration proposée pour la classification

| Temps indicatif | À montrer | Message à transmettre |
|---|---|---|
| 0:00–0:40 | Schéma et fenêtre de 5 cycles | Expliquer les 171 entrées et l’alerte à 30 cycles |
| 0:40–1:30 | Comparatif des seuils FD002 | Passer de 357 à 228 risques manqués sur validation augmente aussi les fausses alertes |
| 1:30–2:15 | Finalistes globaux | Montrer pourquoi le GBT à 0,35 respecte les contraintes |
| 2:15–3:00 | Tableau des 707 moteurs NASA | Comparer 142 et 140 détections sur 159 risques |
| 3:00–4:00 | Manifeste HDFS et résultats SQL | Distinguer les 141 détections du modèle sauvegardé des 142 historiques exportées |

**Phrase de clôture pour l’oral.** « Nous avons suivi les résultats depuis les capteurs jusqu’à PostgreSQL. Le GBT global historique a détecté 142 des 159 moteurs à risque. En rechargeant les modèles réentraînés, nous avons aussi mesuré les écarts avec cette référence et conservé la trace des deux exécutions. »
