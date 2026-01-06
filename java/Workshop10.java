package org.devoxx.spark.lab;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import java.net.URISyntaxException;
import java.nio.file.Paths;

public class Workshop10 {

    public static void main(String[] args) throws URISyntaxException {

        SparkSession spark = SparkSession.builder()
                .appName("Workshop10_SqlTempTable")
                .master("local[*]")
                .getOrCreate();

        
        String path = "/home/user/spark-example/src/main/resources/products.json";

        Dataset<Row> df = spark.read().json(path);

        df.printSchema();
        df.show();

        df.createOrReplaceTempView("movies");

        // 🔹 Ici on utilise "title" (et plus "name")
        Dataset<Row> hooks = spark.sql(
                "SELECT * FROM movies WHERE title LIKE '%Hook%'"
        );

        hooks.show();

        spark.stop();
    }
}
