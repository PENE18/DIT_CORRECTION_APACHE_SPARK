# Spark Master 2 — Exercices RDD & DataFrame

Projet SBT Scala prêt à l'emploi contenant les **3 exercices** du cours Big Data Master 2.

## Structure

```
spark-master2/
├── build.sbt                          ← Configuration SBT (Spark 3.3, Scala 2.12)
├── project/
│   └── plugins.sbt                    ← Plugin sbt-assembly (fat JAR)
├── src/main/
│   ├── resources/data/                ← Fichiers CSV de données
│   │   ├── ventes.csv
│   │   ├── employes.csv
│   │   ├── departements.csv
│   │   ├── commandes.csv
│   │   ├── clients.csv
│   │   └── produits.csv
│   └── scala/exercices/
│       ├── SparkHelper.scala          ← Session Spark partagée + résolution des chemins
│       ├── Main.scala                 ← Point d'entrée (lance 1, 2, 3 ou all)
│       ├── Exercice1_Ventes.scala     ←  Débutant   — RDD & DataFrame
│       ├── Exercice2_RH.scala         ←  Intermédiaire — Jointures & Window Functions
│       └── Exercice3_ECommerce.scala  ←  Expert  — Schémas, Broadcast, Spark SQL
└── output/                            ← Généré à l'exécution (Parquet + CSV)
```

## Prérequis

| Outil  | Version       |
|--------|---------------|
| Java   | 11 ou 17      |
| Scala  | 2.12.15       |
| SBT    | 1.9+          |
| Spark  | 3.3.0 (fourni via SBT en mode `provided` — pas d'installation requise pour `sbt run`) |

> **IntelliJ IDEA** : installez le plugin **Scala** puis ouvrez le dossier comme projet SBT.  
> **Databricks** : uploadez les CSV dans DBFS, adaptez les chemins dans `SparkHelper.dataPath`.

## Lancer les exercices

```bash
# Tous les exercices
sbt "run all"

# Un exercice spécifique
sbt "run 1"
sbt "run 2"
sbt "run 3"
```

## Contenus par exercice

### Exercice 1 — Analyse des Ventes 
- **Q1.1–Q1.5** : RDD — `textFile`, `map`, `filter`, `reduceByKey`, `sortBy`
- **Q1.6–Q1.10** : DataFrame — `read.csv`, `withColumn`, `groupBy`, `agg`, `describe`

### Exercice 2 — Analyse RH & Salaires 
- **Q2.1** : Jointure RDD manuelle via `PairRDD.join()`
- **Q2.2–Q2.4** : Jointures DataFrame, `pivot`, `rank()`
- **Q2.5–Q2.7** : Window Functions — `percent_rank`, `lag`, `percentile_approx`
- **Q2.8–Q2.9** : Budget vs masse salariale, conversion RDD ↔ DataFrame

### Exercice 3 — E-Commerce Multi-Sources 
- **Q3.1–Q3.3** : `StructType` explicites, audit qualité, `na.fill`, `date_format`
- **Q3.4–Q3.7** : Jointures multi-tables, RFM, co-achats, tendance MoM
- **Q3.8–Q3.9** : `broadcast`, `persist(MEMORY_AND_DISK)`, mesure de performance
- **Q3.10** : Spark SQL pur avec CTEs et `RANK() OVER`
- **Q3.11** : Export Parquet (partitionné par segment) + CSV (`coalesce(1)`)

## Notes importantes

- Les chemins CSV sont résolus automatiquement par `SparkHelper.dataPath()`.
- En mode local (`master("local[*]")`), aucun cluster Spark n'est nécessaire.
- `spark.sql.shuffle.partitions = 4` est défini pour éviter les 200 partitions par défaut en local.
