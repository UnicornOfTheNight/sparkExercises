// Workshop3.java
package org.devoxx.spark.lab;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.*;
import org.apache.spark.api.java.function.*;
import scala.Tuple2;

import java.net.URISyntaxException;
import java.nio.file.Paths;
import java.util.Map;

public class Workshop3 {
    public static void main(String[] args) throws URISyntaxException {
        SparkConf conf = new SparkConf()
                .setAppName("Workshop3")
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

        // RDD clé/valeur : (userId, ratingInt)
        JavaPairRDD<Long, Integer> userRatings =
                ratings.mapToPair(r ->
                        new Tuple2<>(r.getUserId(), (int) r.getRating())
                ).cache();

        long count = userRatings.count();
        System.out.println("Count=" + count);

        long userCount = userRatings.keys().distinct().count();
        System.out.println("UserCount=" + userCount);

        // stats par utilisateur
        JavaPairRDD<Long, UserStats> stats = userRatings.aggregateByKey(
                null,
                (Function2<UserStats, Integer, UserStats>) (acc, rating) -> {
                    if (acc == null) return new UserStats(rating);
                    acc.add(rating);
                    return acc;
                },
                (Function2<UserStats, UserStats, UserStats>) (a, b) -> {
                    if (a == null) return b;
                    if (b == null) return a;
                    a.merge(b);
                    return a;
                }
        );

        // affichage
        stats.foreach(t -> {
            long user = t._1;
            UserStats s = t._2;
            System.out.println(String.format(
                    "user=%d\ncount=%d\nmin=%d\nmean=%f\nmax=%d\n",
                    user, s.count, s.min, s.mean(), s.max
            ));
        });

        sc.stop();
    }
}
