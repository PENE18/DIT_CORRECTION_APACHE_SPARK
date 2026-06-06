package exercices

import org.apache.spark.SparkContext
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.{DataFrame, SparkSession}

object SparkHelper {

  /**
   * Crée (ou récupère) une SparkSession configurée pour le mode local.
   * Utilisée par tous les exercices.
   */
  def buildSession(appName: String): SparkSession = {
    val spark = SparkSession.builder()
      .appName(appName)
      .master("local[*]")
      .config("spark.sql.shuffle.partitions", "4") // pratique en local
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    spark
  }

  /**
   * Résout le chemin vers un fichier CSV dans src/main/resources/data/
   * Compatible IntelliJ IDEA et `sbt run`.
   */
  def dataPath(filename: String): String = {
    val resource = getClass.getClassLoader.getResource(s"data/$filename")
    if (resource != null) resource.getPath
    else s"src/main/resources/data/$filename"
  }
  def countNulls(df: DataFrame, name: String): Unit = {
    val nullCondition = df.columns.map(c => col(c).isNull).reduce(_ || _)
    val n = df.filter(nullCondition).count()
    println(s"  Lignes avec ≥1 null dans $name : $n")
  }
}
