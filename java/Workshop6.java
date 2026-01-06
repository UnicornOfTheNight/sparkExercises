package org.devoxx.spark.lab;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.*;
import org.apache.spark.broadcast.Broadcast;
import scala.Tuple2;

import java.net.URISyntaxException;
import java.nio.file.Paths;
import java.util.Map;

public class Workshop6 {

    public static void main(String[] args) throws URISyntaxException {

        SparkConf conf = new SparkConf()
                .setAppName("Workshop6")
                .setMaster("local[*]");
        JavaSparkContext sc = new JavaSparkContext(conf);

        // 1) Charger products.txt : (productId, label)
        String pathProducts = "/home/user/spark-example/src/main/resources/products.txt";

        JavaRDD<String> prodLines = sc.textFile(pathProducts);

        JavaPairRDD<Long, String> productsPairs = prodLines
        .filter(line -> line != null && !line.trim().isEmpty()) // ignorer lignes vides
        .mapToPair(line -> {

            // Nettoie espaces au début/fin
            line = line.trim();

            // Découpe sur tabulation OU plusieurs espaces
            // \\s+ = 1 ou plusieurs espaces/tabulations
            String[] parts = line.split("\\s+", 2);

            // Sécurités
            long id = Long.parseLong(parts[0]);
            String label = parts.length > 1 ? parts[1].trim() : "";

            return new scala.Tuple2<>(id, label);
        });

        Map<Long, String> productsMap = productsPairs.collectAsMap();

        // 2) Broadcast de la map sur tous les workers
        Broadcast<Map<Long, String>> labels = sc.broadcast(productsMap);

        // 3) Charger ratings.txt
        String pathRatings = "/home/user/spark-example/src/main/resources/ratings.txt";

        JavaRDD<String> rawRatings = sc.textFile(pathRatings);

        JavaRDD<Rating> ratings = rawRatings
        .filter(line -> line != null && !line.trim().isEmpty()) // ignorer lignes vides
        .map(line -> {
            String[] parts = line.split("\\s+", 4);
            long userId    = Long.parseLong(parts[0]);
            long movieId   = Long.parseLong(parts[1]);
            int rating     = Integer.parseInt(parts[2]);
            long timestamp = Long.parseLong(parts[3]);
            return new Rating(userId, movieId, rating, timestamp);
        });

        // 4) Imprimer le libellé des films ayant un rating de 5
        ratings.filter(r -> r.getRating() == 5)
               .foreach(r -> {
                   String label = labels.value().get(r.getMovieId());
                   System.out.println("user " + r.getUserId()
                           + " a noté 5 le film : " + label);
               });

        sc.stop();
    }
}
