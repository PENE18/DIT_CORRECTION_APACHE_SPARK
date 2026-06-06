package exercices

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import exercices.SparkHelper._

/**
 * Exercice 2 — Analyse RH & Salaires
 * Niveau :  Intermédiaire
 * Concepts : jointure RDD, Window Functions (rank, percent_rank, lag),
 *            percentile_approx, RDD ↔ DataFrame, StructType
 */
object Exercice2_RH {

  def main(args: Array[String]): Unit = {
    val spark = buildSession("Exercice2 - Analyse RH & Salaires")
    val sc    = spark.sparkContext
    import spark.implicits._

    val empPath  = dataPath("employes.csv")
    val deptPath = dataPath("departements.csv")

    println("\n" + "=" * 60)
    println("   EXERCICE 2 — Analyse RH & Salaires")
    println("=" * 60)

    // ─── Partie A : Jointures & Agrégations ───────────────────────

    println("\n>>> Partie A — Jointures & Agrégations\n")

    // Q2.1 — Jointure RDD manuelle
    println("Q2.1 — Jointure RDD (employés × départements) :")
    val rawEmp  = sc.textFile(empPath)
    val rawDept = sc.textFile(deptPath)

    // Extraire les headers AVANT toute transformation (appel driver, pas dans un task)
    val empHeader  = rawEmp.first()
    val deptHeader = rawDept.first()

    val empRDD: RDD[(String, (String, String, Double))] =
      rawEmp.filter(_ != empHeader).map { line =>
        val c = line.split(",")
        (c(3), (c(1), c(2), c(4).toDouble))
      }

    val deptRDD: RDD[(String, String)] =
      rawDept.filter(_ != deptHeader).map { line =>
        val c = line.split(",")
        (c(0), c(1))
      }

    empRDD.join(deptRDD)
      .map { case (_, ((nom, prenom, salaire), dept)) =>
        f"  $prenom%-10s $nom%-10s | $dept%-15s | $salaire%,.0f FCFA"
      }.collect().foreach(println)

    // Chargement DataFrames pour la suite
    val dfEmp  = spark.read.option("header","true").option("inferSchema","true").csv(empPath)
    val dfDept = spark.read.option("header","true").option("inferSchema","true").csv(deptPath)
    val dfJoined = dfEmp.join(dfDept, "id_departement")

    // Q2.2 — Salaire moyen / min / max par département
    println("\nQ2.2 — Salaire moyen, min, max par département :")
    dfJoined.groupBy("nom_departement")
      .agg(
        round(avg("salaire"), 0).alias("salaire_moyen"),
        min("salaire").alias("salaire_min"),
        max("salaire").alias("salaire_max")
      )
      .orderBy(col("salaire_moyen").desc)
      .show()

    // Q2.3 — Écart salarial Homme / Femme
    println("Q2.3 — Écart salarial H/F par département :")
    val pivotGenre = dfJoined
      .groupBy("nom_departement")
      .pivot("genre", Seq("M", "F"))
      .agg(round(avg("salaire"), 0))

    pivotGenre
      .withColumn("ecart_absolu",    col("M") - col("F"))
      .withColumn("ecart_relatif_%", round((col("M") - col("F")) / col("F") * 100, 2))
      .show()

    // Q2.4 — Top 3 salaires par département (Window)
    println("Q2.4 — Top 3 salaires par département :")
    val windowDept = Window.partitionBy("nom_departement").orderBy(col("salaire").desc)

    dfJoined
      .withColumn("rang", rank().over(windowDept))
      .filter(col("rang") <= 3)
      .select("nom_departement", "prenom", "nom", "salaire", "rang")
      .orderBy("nom_departement", "rang")
      .show()

    // ─── Partie B : Window Functions avancées ─────────────────────

    println("\n>>> Partie B — Window Functions & Analyses Avancées\n")

    // Q2.5 — Rang & percentile salarial
    println("Q2.5 — Rang et percentile salarial :")
    val deptWin   = Window.partitionBy("nom_departement").orderBy(col("salaire").desc)
    val globalWin = Window.orderBy(col("salaire").desc)

    dfJoined
      .withColumn("rang_departement",  rank().over(deptWin))
      .withColumn("rang_global",       rank().over(globalWin))
      .withColumn("percentile_salaire", round(percent_rank().over(deptWin), 2))
      .select("prenom","nom","nom_departement","salaire",
        "rang_departement","rang_global","percentile_salaire")
      .orderBy("nom_departement","rang_departement")
      .show()

    // Q2.6 — Salaire cumulatif par département
    println("Q2.6 — Salaire cumulatif (trié par ancienneté) :")
    val windowCumul = Window
      .partitionBy("nom_departement")
      .orderBy("anciennete_annees")
      .rowsBetween(Window.unboundedPreceding, Window.currentRow)

    dfJoined
      .withColumn("salaire_cumulatif", sum("salaire").over(windowCumul))
      .select("nom_departement","prenom","nom","anciennete_annees","salaire","salaire_cumulatif")
      .orderBy("nom_departement","anciennete_annees")
      .show()

    // Q2.7 — Anomalies salariales (outliers > 1.5 × médiane)
    println("Q2.7 — Employés au-dessus de 1.5× la médiane départementale :")
    val dfMediane = dfJoined
      .groupBy("nom_departement")
      .agg(
        expr("percentile_approx(salaire, 0.5)").alias("mediane_dept")
      )


    dfJoined.join(dfMediane, "nom_departement")
      .filter(col("salaire") > col("mediane_dept") * 1.5)
      .select("prenom","nom","nom_departement","salaire","mediane_dept")
      .show()

    // Q2.8 — Masse salariale vs budget alloué
    println("Q2.8 — Budget utilisé vs alloué par département :")
    val masseSalariale = dfJoined
      .groupBy("id_departement")
      .agg((sum("salaire") * 12).alias("masse_salariale_annuelle"))

    masseSalariale.join(dfDept, "id_departement")
      .withColumn("taux_utilisation_%",
        round(col("masse_salariale_annuelle") / col("budget_annuel") * 100, 2))
      .select("nom_departement","masse_salariale_annuelle","budget_annuel","taux_utilisation_%")
      .orderBy(col("taux_utilisation_%").desc)
      .show()

    // Q2.9 — DataFrame → RDD → salaire ×2 → DataFrame
    println("Q2.9 — Conversion DF → RDD → DF (salaire moyen doublé) :")
    val dfSalaireMoyen = dfJoined
      .groupBy("nom_departement")
      .agg(round(avg("salaire"), 0).alias("salaire_moyen"))

    val schema = StructType(Array(
      StructField("nom_departement", StringType, false),
      StructField("salaire_moyen",   DoubleType, false)
    ))

    val rddModifie: RDD[Row] = dfSalaireMoyen.rdd.map { row =>
      Row(row.getString(0), row.getDouble(1) * 2)
    }

    spark.createDataFrame(rddModifie, schema).show()

    spark.stop()
  }
}