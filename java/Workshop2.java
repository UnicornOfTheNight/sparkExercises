// Workshop2.java
package org.devoxx.spark.lab;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.*;
import org.apache.spark.storage.StorageLevel;

import java.net.URISyntaxException;
import java.nio.file.Paths;

public class Workshop2 {
    public static void main(String[] args) throws URISyntaxException {
        SparkConf conf = new SparkConf()
                .setAppName("Workshop2")
                .setMaster("local[*]");
        JavaSparkContext sc = new JavaSparkContext(conf);

        String path = "/home/user/spark-example/src/main/resources/ratings.txt";
        System.out.println("Fichier utilisé : " + path);

        JavaRDD<String> lines = sc.textFile(path);

        JavaRDD<Rating> ratings = lines.map(line -> {
            String[] f = line.split("\\t");
            return new Rating(
                    Long.parseLong(f[0]),
                    Long.parseLong(f[1]),
                    Double.parseDouble(f[2]),
                    Long.parseLong(f[3])
            );
        });

        JavaRDD<Rating> user200 = ratings
                .filter(r -> r.getUserId() == 1L)
                .persist(StorageLevel.MEMORY_AND_DISK());

        JavaDoubleRDD userRatings = user200.mapToDouble(Rating::getRating);

        long count = userRatings.count();
        double min = userRatings.min();
        double max = userRatings.max();
        double mean = userRatings.mean();

        // on pourrait réutiliser user200 ou userRatings sans relire le fichier
        user200.unpersist();

        System.out.println(String.format(
                "count=%d\nmin=%f\nmean=%f\nmax=%f",
                count, min, mean, max
        ));

        sc.stop();
    }
}
