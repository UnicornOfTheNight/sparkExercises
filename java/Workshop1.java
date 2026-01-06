package org.devoxx.spark.lab;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaDoubleRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;

public class Workshop1 {
    public static void main(String[] args) {

        SparkConf conf = new SparkConf()
                .setAppName("Workshop1")
                .setMaster("local[*]");
        JavaSparkContext sc = new JavaSparkContext(conf);

        // *** CHEMIN LOCAL SIMPLE ***
        String path = "/home/user/spark-example/src/main/resources/ratings.txt";
        System.out.println("Fichier utilisé : " + path);

        JavaRDD<String> lines = sc.textFile(path);

        JavaRDD<Rating> ratings = lines.map(line -> {
            String[] f = line.split("\\t");
            long userId = Long.parseLong(f[0]);
            long productId = Long.parseLong(f[1]);
            double rating = Double.parseDouble(f[2]);
            long ts = Long.parseLong(f[3]);
            return new Rating(userId, productId, rating, ts);
        });

        JavaRDD<Rating> user200 = ratings.filter(r -> r.getUserId() == 1L);

        JavaDoubleRDD userRatings = user200.mapToDouble(Rating::getRating);

        long count = userRatings.count();
        double min = userRatings.min();
        double max = userRatings.max();
        double mean = userRatings.mean();

        System.out.println("count=" + count);
        System.out.println("min=" + min);
        System.out.println("mean=" + mean);
        System.out.println("max=" + max);

        sc.stop();
    }
}
