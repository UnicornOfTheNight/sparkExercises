package org.devoxx.spark.lab;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

public class Workshop9 {

    public static void main(String[] args) {

        // Création du SparkSession (remplace SQLContext dans les versions récentes)
        SparkSession spark = SparkSession.builder()
                .appName("Workshop9_LoadJson")
                .master("local[*]")
                .getOrCreate();

        // Si products.json est dans src/main/resources, on récupère son chemin
        String path = "/home/user/spark-example/src/main/resources/products.json";

        // Chargement du JSON en Dataset<Row> (équivalent DataFrame)
        Dataset<Row> df = spark.read()
                .format("json")
                .load(path);

        df.printSchema(); // affiche le schéma inféré
        df.show();        // affiche quelques lignes

        spark.stop();
    }
}
