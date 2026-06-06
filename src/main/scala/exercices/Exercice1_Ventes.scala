package exercices

import org.apache.spark.sql.functions._
import exercices.SparkHelper._

/**
 * Exercice 1 — Analyse des Ventes
 * Niveau :  Débutant
 * Concepts : sc.textFile, map, filter, reduceByKey, sortBy,
 *            spark.read.csv, withColumn, groupBy, agg, describe
 */
object Exercice1_Ventes {

  def main(args: Array[String]): Unit = {
    val spark = buildSession("Exercice1 - Analyse des Ventes")
    val sc    = spark.sparkContext
    import spark.implicits._

    val path = dataPath("ventes.csv")

    println("\n" + "=" * 60)
    println("   EXERCICE 1 — Analyse des Ventes")
    println("=" * 60)

    // ─── Partie A : RDD ───────────────────────────────────────────

    println("\n>>> Partie A — RDD\n")

    val rawRDD = sc.textFile(path)
    val header = rawRDD.first()
    val dataRDD = rawRDD.filter(line => line != header)

    // Q1.1 — Chargement & comptage
    println("Q1.1 — Nombre total de ventes :")
    println(s"  → ${dataRDD.count()} ventes")

    // Q1.2 — Chiffre d'affaires total
    val caTotal = dataRDD.map { line =>
      val cols = line.split(",")
      val quantite      = cols(3).toDouble
      val prixUnitaire  = cols(4).toDouble
      quantite * prixUnitaire
    }.reduce(_ + _)
    println(f"\nQ1.2 — CA Total : $caTotal%,.2f €")

    // Q1.3 — Filtrer par catégorie
    val electroRDD = dataRDD.filter(_.split(",")(2) == "Electronique")
    println(s"\nQ1.3 — Ventes Electronique : ${electroRDD.count()}")

    // Q1.4 — CA par ville
    println("\nQ1.4 — CA par ville (décroissant) :")
    val caParVille = dataRDD.map { line =>
      val cols = line.split(",")
      (cols(5), cols(3).toDouble * cols(4).toDouble)
    }.reduceByKey(_ + _)
      .sortBy(_._2, ascending = false)

    caParVille.collect().foreach { case (ville, ca) =>
      println(f"  $ville%-15s : $ca%10.2f €")
    }

    // Q1.5 — Produit le plus vendu en quantité
    val topProduit = dataRDD.map { line =>
      val cols = line.split(",")
      (cols(1), cols(3).toInt)
    }.reduceByKey(_ + _)
      .sortBy(_._2, ascending = false)
      .first()
    println(f"\nQ1.5 — Produit le plus vendu : ${topProduit._1} (${topProduit._2} unités)")

    // ─── Partie B : DataFrame ─────────────────────────────────────

    println("\n>>> Partie B — DataFrame\n")

    // Q1.6 — Chargement avec schéma automatique
    val df = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv(path)

    println("Q1.6 — Schéma inféré :")
    df.printSchema()
    println("5 premières lignes :")
    df.show(5)

    // Q1.7 — Colonne calculée
    val dfWithCA = df.withColumn(
      "chiffre_affaires",
      col("quantite") * col("prix_unitaire")
    )
    println("Q1.7 — DataFrame avec chiffre_affaires :")
    dfWithCA.show()

    // Q1.8 — Agrégation par catégorie
    println("Q1.8 — Agrégation par catégorie :")
    dfWithCA.groupBy("categorie")
      .agg(
        round(sum("chiffre_affaires"), 2).alias("CA_total"),
        sum("quantite").alias("quantite_totale"),
        count("id_vente").alias("nb_transactions")
      )
      .orderBy(col("CA_total").desc)
      .show()

    // Q1.9 — Statistiques descriptives
    println("Q1.9 — Statistiques descriptives :")
    dfWithCA.describe("quantite", "prix_unitaire").show()

    // Q1.10 — Filtrage combiné
    println("Q1.10 — Ventes prix_unitaire > 100 ET ville = Dakar (CA décroissant) :")
    dfWithCA
      .filter(col("prix_unitaire") > 100 && col("ville") === "Dakar")
      .orderBy(col("chiffre_affaires").desc)
      .select("produit", "ville", "quantite", "prix_unitaire", "chiffre_affaires")
      .show()

    spark.stop()
  }
}
