// Workshop5.java
package org.devoxx.spark.lab;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.*;
import org.apache.spark.api.java.function.VoidFunction;
import org.apache.spark.util.LongAccumulator;

import java.net.URISyntaxException;
import java.nio.file.Paths;

public class Workshop5 {
    public static void main(String[] args) throws URISyntaxException {
        SparkConf conf = new SparkConf()
                .setAppName("Workshop5")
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

        JavaPairRDD<Long, Integer> userRatings =
                ratings.mapToPair(r ->
                        new scala.Tuple2<>(r.getUserId(), (int) r.getRating())
                );

        JavaPairRDD<Long, UserStats> allRDDs = userRatings.aggregateByKey(
                null,
                (acc, rating) -> {
                    if (acc == null) return new UserStats(rating);
                    acc.add(rating);
                    return acc;
                },
                (a, b) -> {
                    if (a == null) return b;
                    if (b == null) return a;
                    a.merge(b);
                    return a;
                }
        );

        LongAccumulator accumSum = sc.sc().longAccumulator("sum");
        LongAccumulator accumCount = sc.sc().longAccumulator("count");

        allRDDs.foreach((VoidFunction<scala.Tuple2<Long, UserStats>>) t -> {
            UserStats s = t._2;
            accumSum.add(s.sum);
            accumCount.add(s.count);
        });

        double globalMean =
                accumSum.value() * 1.0 / accumCount.value();

        System.out.println("global mean = " + globalMean);

        sc.stop();
    }
}
