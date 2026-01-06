// Workshop4.java
package org.devoxx.spark.lab;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.*;
import org.apache.spark.api.java.function.PairFlatMapFunction;
import scala.Tuple2;

import java.net.URISyntaxException;
import java.nio.file.Paths;
import java.util.*;

public class Workshop4 {
    public static void main(String[] args) throws URISyntaxException {
        SparkConf conf = new SparkConf()
                .setAppName("Workshop4")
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
                        new Tuple2<>(r.getUserId(), (int) r.getRating())
                );

        // groupByKey + cache : (userId -> Iterable<rating>)
        JavaPairRDD<Long, Iterable<Integer>> cachedRDD =
                userRatings.groupByKey().cache();

        long count = cachedRDD.count();
        System.out.println("usercount=" + count);

        JavaPairRDD<Long, UserStats> allRDDs =
                cachedRDD.mapPartitionsToPair(
                        (PairFlatMapFunction<Iterator<Tuple2<Long, Iterable<Integer>>>, Long, UserStats>) it -> {
                            List<Tuple2<Long, UserStats>> out = new ArrayList<>();
                            while (it.hasNext()) {
                                Tuple2<Long, Iterable<Integer>> t = it.next();
                                long user = t._1;
                                Iterable<Integer> vals = t._2;
                                UserStats s = null;
                                for (int v : vals) {
                                    if (s == null) s = new UserStats(v);
                                    else s.add(v);
                                }
                                if (s != null) {
                                    out.add(new Tuple2<>(user, s));
                                }
                            }
                            return out.iterator();
                        });

        allRDDs.filter(t -> t._1 == 315L).foreach(t -> {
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
