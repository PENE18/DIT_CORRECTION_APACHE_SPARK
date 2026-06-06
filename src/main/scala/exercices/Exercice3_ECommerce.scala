package exercices

import org.apache.spark.sql.{DataFrame}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.storage.StorageLevel
import exercices.SparkHelper._

/**
 * Exercice 3 — Analyse E-Commerce Multi-Sources
 * Niveau :  Expert
 * Concepts : StructType, qualité des données, broadcast join,
 *            persist/cache, Spark SQL (CTEs, RANK OVER), export Parquet/CSV
 */
object Exercice3_ECommerce {

  def main(args: Array[String]): Unit = {
    val spark = buildSession("Exercice3 - Analyse E-Commerce")
    import spark.implicits._

    val cmdPath  = dataPath("commandes.csv")
    val cltPath  = dataPath("clients.csv")
    val prdPath  = dataPath("produits.csv")

    println("\n" + "=" * 60)
    println("   EXERCICE 3 — Analyse E-Commerce Multi-Sources")
    println("=" * 60)

    // ─── Partie A : Schémas explicites & qualité des données ──────

    println("\n>>> Partie A — Schémas Explicites & Qualité des Données\n")

    // Q3.1 — Schémas manuels (StructType)
    val schemaCommandes = StructType(Array(
      StructField("id_commande",   StringType,  false),
      StructField("id_client",     StringType,  false),
      StructField("id_produit",    StringType,  false),
      StructField("quantite",      IntegerType, false),
      StructField("statut",        StringType,  true),
      StructField("date_commande", DateType,    true),
      StructField("remise_pct",    DoubleType,  true)
    ))

    val schemaClients = StructType(Array(
      StructField("id_client",        StringType, false),
      StructField("nom_client",       StringType, true),
      StructField("ville",            StringType, true),
      StructField("segment",          StringType, true),
      StructField("date_inscription", DateType,   true)
    ))

    val schemaProduits = StructType(Array(
      StructField("id_produit",       StringType,  false),
      StructField("nom_produit",      StringType,  true),
      StructField("categorie",        StringType,  true),
      StructField("prix_base",        DoubleType,  true),
      StructField("fournisseur",      StringType,  true),
      StructField("stock_disponible", IntegerType, true)
    ))

    val dfCommandes = spark.read
      .option("header", "true")
      .option("dateFormat", "yyyy-MM-dd")
      .schema(schemaCommandes)
      .csv(cmdPath)

    val dfClients = spark.read
      .option("header", "true")
      .option("dateFormat", "yyyy-MM-dd")
      .schema(schemaClients)
      .csv(cltPath)

    val dfProduits = spark.read
      .option("header", "true")
      .schema(schemaProduits)
      .csv(prdPath)

    println("Q3.1 — Schémas chargés manuellement :")
    dfCommandes.printSchema()
    dfClients.printSchema()
    dfProduits.printSchema()

    // Q3.2 — Audit qualité des données
    println("Q3.2 — Audit qualité :")

    dfCommandes.filter(col("quantite").isNull).count()
    countNulls(dfCommandes, "commandes")
    countNulls(dfClients,   "clients")
    countNulls(dfProduits,  "produits")
    dfCommandes.show(5)
    dfClients.show(5)
    dfProduits.show(5)

    println("\n  Répartition des statuts de commande :")
    val total = dfCommandes.count().toDouble
    dfCommandes.groupBy("statut")
      .agg(
        count("*").alias("nb"),
        round(count("*") / total * 100, 1).alias("pct_%")
      )
      .show()

    println("  Produits à réapprovisionner (stock < 20) :")
    dfProduits.filter(col("stock_disponible") < 20)
      .select("nom_produit", "stock_disponible")
      .orderBy("stock_disponible")
      .show()
//fillna
    // Q3.3 — Nettoyage & enrichissement
    val dfCommandesClean = dfCommandes
      .na.fill(0.0, Seq("remise_pct"))
      .withColumn("annee_mois", date_format(col("date_commande"), "yyyy-MM"))
  //    .groupBy("annee_mois")
    //  .agg(count("*").alias("nbr_command"))
     // .orderBy("annee_mois")
    dfCommandesClean.show(5)

    val dfClientsEnriched = dfClients
      .withColumn("jours_depuis_inscription",
        datediff(current_date(), col("date_inscription")))

    println("Q3.3 — Clients enrichis (jours depuis inscription) :")
    dfClientsEnriched.select("nom_client","segment","jours_depuis_inscription").show()

    // ─── Partie B : Analyses métier complexes ─────────────────────

    println("\n>>> Partie B — Analyses Métier Complexes\n")

    // Q3.4 — CA net par commande livrée
    val dfCANet = dfCommandesClean
      .filter(col("statut") === "livré")
      .join(dfProduits, "id_produit")
      .join(dfClients,  "id_client")
      .withColumn("ca_net",
        round(col("quantite") * col("prix_base") * (lit(1) - col("remise_pct")), 0))
      .select("id_commande","nom_client","segment","nom_produit",
              "categorie","quantite","prix_base","remise_pct","ca_net","date_commande")

    println("Q3.4 — CA net par commande livrée :")
    dfCANet.orderBy(col("ca_net").desc).show(truncate = false)

    // Q3.5 — Segmentation RFM
    val windowtime = Window.partitionBy("id_client").orderBy(col("date_commande").desc)
    dfCommandesClean
      .filter(col("statut")==="livré")
      .withColumn("last_day",row_number().over(windowtime))
      .filter(col("last_day")===1)
      .withColumn("nbr_jr",datediff(current_date(), col("date_commande"))).show(5)


    println("Q3.5 — Segmentation RFM par client :")
    dfCommandesClean
      .filter(col("statut") === "livré")
      .join(dfProduits, "id_produit")
      .withColumn("ca_net", col("quantite") * col("prix_base") * (lit(1) - col("remise_pct")))
      .groupBy("id_client")
      .agg(
        datediff(current_date(), max("date_commande")).alias("R_recency_jours"),
        count("id_commande").alias("F_frequency"),
        round(sum("ca_net"), 0).alias("M_monetary_fcfa")
      )
      .join(dfClients, "id_client")
      .select("nom_client","segment","R_recency_jours","F_frequency","M_monetary_fcfa")
      .orderBy(col("M_monetary_fcfa").desc)
      .show(truncate = false)
    //(1  ,2,3)*(1  ,2,3)=(1,1),(1,2)(1,3)(2,1),(2,2)(2,3)(3,1),(3,2)(3,3)
    // Q3.6 — Analyse de co-achats
    println("Q3.6 — Top 5 paires de produits co-achetés :")
    val dfLivres = dfCommandesClean
      .filter(col("statut") === "livré")
      .select("id_client","id_produit")
println("########### brainstorming ########")
    dfLivres.alias("a")
      .join(dfLivres.alias("b"),
        col("a.id_client") === col("b.id_client") &&
          col("a.id_produit")=!=col("b.id_produit"))
      .orderBy("a.id_client","a.id_produit").show(40)

    val coAchats = dfLivres.alias("a")
      .join(dfLivres.alias("b"),
        col("a.id_client") === col("b.id_client") &&
        col("a.id_produit") < col("b.id_produit"))
      .groupBy(
        col("a.id_produit").alias("produit_1"),
        col("b.id_produit").alias("produit_2"))
      .agg(count("*").alias("nb_co_achats"))
      .orderBy(col("nb_co_achats").desc)
      .limit(5)

    coAchats
      .join(dfProduits.select(
              col("id_produit").alias("produit_1"),
              col("nom_produit").alias("nom_produit_1")), "produit_1")
      .join(dfProduits.select(
              col("id_produit").alias("produit_2"),
              col("nom_produit").alias("nom_produit_2")), "produit_2")
      .select("nom_produit_1","nom_produit_2","nb_co_achats")
      .show(truncate = false)

    // Q3.7 — Tendance mensuelle MoM
    println("Q3.7 — Tendance CA mensuel (croissance MoM) :")
    val dfMensuel = dfCANet
      .withColumn("annee_mois", date_format(col("date_commande"), "yyyy-MM"))
      .groupBy("annee_mois")
      .agg(round(sum("ca_net"), 0).alias("ca_mensuel"))
      .orderBy("annee_mois")

    val windowMois = Window.orderBy("annee_mois")
    dfMensuel
      .withColumn("ca_precedent", lag("ca_mensuel", 1).over(windowMois))
      .withColumn("croissance_mom_%",
        round((col("ca_mensuel") - col("ca_precedent")) / col("ca_precedent") * 100, 1))
      .show()

    // ─── Partie C : Optimisation & Spark SQL ──────────────────────

    println("\n>>> Partie C — Optimisation & Spark SQL\n")

    // Q3.8 — Broadcast Join
    println("Q3.8 — Plan SANS broadcast :")
    dfCommandesClean.filter(col("statut") === "livré")
      .join(dfProduits, "id_produit")
      .join(dfClients, "id_client")
      .explain(true)

    println("\nQ3.8 — Plan AVEC broadcast :")
    val dfBroadcast = dfCommandesClean.filter(col("statut") === "livré")
      .join(broadcast(dfProduits), "id_produit")
      .join(broadcast(dfClients),  "id_client")
      .withColumn("ca_net", col("quantite") * col("prix_base") * (lit(1) - col("remise_pct")))
    dfBroadcast.explain(true)
    println("CA total (avec broadcast) :")
    dfBroadcast.agg(round(sum("ca_net"), 0).alias("CA_Total")).show()

    // Q3.9 — Partitionnement & Cache
    println("Q3.9 — Partitionnement par id_client :")
    val dfCommandesPart = dfCommandesClean.repartition(4, col("id_client"))
    println(s"  Nombre de partitions : ${dfCommandesPart.rdd.getNumPartitions}")

    val dfJoinedCached = dfCANet.persist(StorageLevel.MEMORY_AND_DISK)

    val t0 = System.currentTimeMillis()
    dfJoinedCached.agg(sum("ca_net")).show()
    println(s"  1er appel (mise en cache) : ${System.currentTimeMillis() - t0} ms")

    val t1 = System.currentTimeMillis()
    dfJoinedCached.agg(sum("ca_net")).show()
    println(s"  2e appel  (depuis cache)  : ${System.currentTimeMillis() - t1} ms")

    dfJoinedCached.unpersist()

    // Q3.10 — Spark SQL complet avec CTEs
    // Si on a des  Datawarehouse qui contient des tables Hive pas besoin createOrReplaceTempView
    println("Q3.10 — Rapport final via Spark SQL :")
    dfCommandes.createOrReplaceTempView("commandes")
    dfProduits.createOrReplaceTempView("produits")
    dfClients.createOrReplaceTempView("clients")

    val rapportFinal = spark.sql("""
      WITH commandes_livrees AS (
        SELECT
          c.id_client,
          c.id_produit,
          p.nom_produit,
          p.categorie,
          c.quantite,
          ROUND(c.quantite * p.prix_base * (1 - COALESCE(c.remise_pct, 0)), 0) AS ca_net
        FROM commandes c
        JOIN produits p ON c.id_produit = p.id_produit
        WHERE c.statut = 'livré'
      ),
      stats_client AS (
        SELECT
          id_client,
          COUNT(*)      AS nb_commandes,
          SUM(ca_net)   AS ca_total,
          SUM(quantite) AS total_unites
        FROM commandes_livrees
        GROUP BY id_client
      ),
      produit_favori AS (
        SELECT id_client, nom_produit AS produit_prefere
        FROM (
          SELECT id_client, nom_produit,
                 RANK() OVER (PARTITION BY id_client ORDER BY SUM(quantite) DESC) AS rnk
          FROM commandes_livrees
          GROUP BY id_client, nom_produit
        ) ranked
        WHERE rnk = 1
      ),
      categorie_dominante AS (
        SELECT id_client, categorie AS categorie_dominante
        FROM (
          SELECT id_client, categorie,
                 RANK() OVER (PARTITION BY id_client ORDER BY SUM(quantite) DESC) AS rnk
          FROM commandes_livrees
          GROUP BY id_client, categorie
        ) ranked
        WHERE rnk = 1
      )
      SELECT
        cl.nom_client,
        cl.segment,
        cl.ville,
        s.nb_commandes,
        s.ca_total          AS ca_net_total_fcfa,
        p.produit_prefere,
        cat.categorie_dominante
      FROM stats_client s
      JOIN clients cl  ON s.id_client = cl.id_client
      JOIN produit_favori p    ON s.id_client = p.id_client
      JOIN categorie_dominante cat ON s.id_client = cat.id_client
      ORDER BY s.ca_total DESC
    """)

    rapportFinal.show(truncate = false)

    // Q3.11 — Export Parquet + CSV
    println("Q3.11 — Export des résultats :")

    rapportFinal
      .write
      .partitionBy("segment")
      .mode("overwrite")
      .parquet("output/rapport_parquet")
    println("   Rapport exporté en Parquet (partitionné par segment) → output/rapport_parquet/")

    rapportFinal
      .coalesce(1)
      .write
      .option("header", "true")
      .mode("overwrite")
      .csv("output/rapport_csv")
    println("   Rapport exporté en CSV (un seul fichier) → output/rapport_csv/")

    spark.stop()
    println("\n Exercice 3 terminé.")
  }
}
