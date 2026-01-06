package org.devoxx.spark.lab;

import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import java.nio.file.Paths;

public class Workshop8 {

    public static void main(String[] args) throws Exception {

        // SparkSession = point d’entrée Spark SQL (remplace SQLContext)
        SparkSession spark = SparkSession.builder()
                .appName("Workshop8_Dataframe")
                .master("local[*]")
                .getOrCreate();

        // On récupère un JavaSparkContext à partir du SparkSession
        JavaSparkContext sc = new JavaSparkContext(spark.sparkContext());

        String pathProducts = "/home/user/spark-example/src/main/resources/products.txt";

        // RDD<Movie>
        JavaRDD<Movie> moviesRdd = sc.textFile(pathProducts)
                .filter(line -> line != null && !line.trim().isEmpty())
                .map(line -> line.split("\\s+", 2))
                .map(parts -> new Movie(
                        Long.parseLong(parts[0]),
                        parts[1]
                ));

        // ★ DataFrame moderne = Dataset<Row> côté Java
        Dataset<Row> df = spark.createDataFrame(moviesRdd, Movie.class);

        df.printSchema();
        df.show(false); // false => ne tronque pas les colonnes

        spark.stop();
    }
}
