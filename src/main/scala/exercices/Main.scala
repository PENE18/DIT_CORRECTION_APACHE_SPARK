package exercices

/**
 * Point d'entrée principal — lance les 3 exercices à la suite.
 * Vous pouvez aussi exécuter chaque objet indépendamment dans IntelliJ.
 */
object Main {
  def main(args: Array[String]): Unit = {
    println("\n Spark Master 2 — Exercices Pratiques RDD & DataFrame\n")

    val exercice = if (args.nonEmpty) args(0) else "all"

    exercice match {
      case "1"   => Exercice1_Ventes.main(Array.empty)
      case "2"   => Exercice2_RH.main(Array.empty)
      case "3"   => Exercice3_ECommerce.main(Array.empty)
      case "all" =>
        Exercice1_Ventes.main(Array.empty)
        Exercice2_RH.main(Array.empty)
        Exercice3_ECommerce.main(Array.empty)
      case _ =>
        println(s"Exercice inconnu : $exercice. Utilisez 1, 2, 3 ou all.")
    }
  }
}
