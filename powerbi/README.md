# Power BI — Synthèse des benchmarks Big Data

Sur le poste de destination, ouvrir **Transformer les données → Éditeur avancé** dans le fichier PBIX et remplacer la valeur de `DossierBenchmarks` par le chemin local complet de `docs\resultats-benchmarks`. Appliquer les changements et actualiser la page. Le fichier `.pq` seul ne modifie pas la requête intégrée au rapport.

Le fichier local `Synthese_Big_Data.pbix` contient une seule page, **Synthèse Big Data**. Conserver cette page. Les résultats ML sont consultables dans React.

La page couvre **FD001, FD002, FD003 et FD004**. Elle affiche les chiffres de référence tirés des 12 CSV du dépôt. L’exploration détaillée reste disponible dans le Benchmark Explorer React.

## 1. Charger les 12 CSV

1. Dans **Power BI Desktop**, ouvrir **Accueil → Transformer les données**. Dans Power Query, créer une **Requête vide**.
2. Ouvrir **Éditeur avancé**, coller le contenu de [benchmarks.pq](benchmarks.pq) et vérifier le chemin `DossierBenchmarks`.
3. Nommer la requête **Benchmarks**, puis choisir **Fermer et appliquer**. La requête lit neuf mesures de stockage, six mesures d’accès et dix-huit mesures de scalabilité par jeu. Elle interprète les décimales du CSV avec la culture `en-US`. Les métriques absentes d’une étude restent vides.
4. Importer le [thème rose](theme-maintenance.json) via **Affichage → Thèmes → Rechercher des thèmes**.

## 2. Créer les mesures DAX

Dans **Modélisation → Nouvelle mesure**, coller chaque ligne séparément. Les mesures de temps conservent les filtres du graphique, notamment le jeu, le format et le facteur. Si Power BI est configuré pour utiliser les séparateurs DAX localisés, remplacer les virgules entre arguments par des points-virgules.

```dax
Mesures archivées = COUNTROWS(Benchmarks)
Expériences = DISTINCTCOUNT(Benchmarks[Étude])
Jeux couverts = DISTINCTCOUNT(Benchmarks[Jeu])
Taille médiane (Mo) = DIVIDE(MEDIAN(Benchmarks[bytes]), 1000000)
Lecture cycle médiane (ms) = MEDIAN(Benchmarks[point_ms])
Historique médian (ms) = MEDIAN(Benchmarks[history_ms])
Lecture complète médiane (ms) = MEDIAN(Benchmarks[full_ms])
Écriture médiane (ms) = MEDIAN(Benchmarks[write_ms])
```

## 3. Composer la page « Synthèse Big Data »

| Zone | Visuel | Champs et réglages |
|---|---|---|
| En-tête | Segment `Jeu` et trois cartes | `Jeux couverts`, `Expériences`, `Mesures archivées`. Le segment s’applique à tous les visuels. |
| Stockage | Histogramme groupé | Axe `Jeu`, légende `Format`, valeur `Taille médiane (Mo)`. Filtre sur le visuel `Étude = stockage`. |
| Accès ciblés | Barres groupées | Axe `Jeu`, légende `Format`, valeur `Lecture cycle médiane (ms)`. Ajouter `Historique médian (ms)` aux info-bulles et filtrer `Étude = acces`. |
| Scalabilité | Courbe avec petits multiples | Axe `Facteur`, légende `Format`, petits multiples `Jeu`, valeur `Lecture complète médiane (ms)`. Filtrer `Étude = scalabilite`. Régler `Facteur` sur **Ne pas résumer** et afficher ×1, ×2 et ×4. |

Les filtres de visuel gardent le test d’accès à volume d’origine séparé des mesures ×1 de la campagne de scalabilité. Les quatre jeux ont des nombres de lignes différents. Dans le rapport, associer chaque facteur à son jeu avant de comparer les latences.

## 4. Vérifier avant d’enregistrer le rapport

| Contrôle | Résultat attendu |
|---|---|
| Cartes sans filtre | **4 jeux**, **3 études**, **132 mesures** |
| Carte de mesures avec FD002, FD003 ou FD004 seul | **33 mesures** pour le jeu sélectionné |
| Stockage FD004, Parquet | **2,217 Mo** affichés à trois décimales, soit 2 216 978 octets |
| Accès ciblé FD004, lecture d’un cycle | **3,99 ms** pour HBase et **229,53 ms** pour Parquet |

Enregistrer le rapport Power BI Desktop en `.pbix` après ces contrôles. Les données NASA brutes et les historiques de capteurs restent sur la chaîne Hive → export local → HBase → FastAPI → React. Aucun export supplémentaire n’est nécessaire pour les benchmarks Power BI.
