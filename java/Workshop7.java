package org.devoxx.spark.lab;

import org.apache.spark.SparkConf;
import org.apache.spark.streaming.Durations;
import org.apache.spark.streaming.api.java.*;
import org.apache.spark.api.java.function.FlatMapFunction;
import org.apache.spark.api.java.function.Function2;
import org.apache.spark.api.java.function.PairFunction;
import scala.Tuple2;

import java.util.Arrays;
import java.util.Iterator;

public class Workshop7{

    public static void main(String[] args) throws Exception {

        SparkConf conf = new SparkConf()
                .setAppName("Workshop7")
                .setMaster("local[*]");

        // batch interval = 1 seconde
        JavaStreamingContext ssc =
                new JavaStreamingContext(conf, Durations.seconds(1));

        // nécessaire pour les opérations stateful (fenêtres)
        ssc.checkpoint("/tmp/spark");

        // On lit les lignes envoyées sur localhost:7777 (nc -l localhost 7777)
        JavaReceiverInputDStream<String> lines =
                ssc.socketTextStream("127.0.0.1", 7777);

        // Découper en mots
        JavaDStream<String> words = lines.flatMap(
                (FlatMapFunction<String, String>) line -> {
                    String[] parts = line.split("\\s+");
                    return Arrays.asList(parts).iterator();
                });

        // (mot, 1)
        JavaPairDStream<String, Integer> pairs =
                words.mapToPair(
                        (PairFunction<String, String, Integer>) word ->
                                new Tuple2<>(word, 1));

        // Fenêtre glissante de 30s, slide de 30s :
        // nombre d’occurrences de chaque mot dans les 30 dernières secondes
        JavaPairDStream<String, Integer> res =
                pairs.reduceByKeyAndWindow(
                        (Function2<Integer, Integer, Integer>) (a, b) -> a + b, // ajout
                        Durations.seconds(30),  // taille fenêtre
                        Durations.seconds(30)); // pas de la fenêtre

        // On checkpoint le résultat pour la tolérance aux pannes
        //res.checkpoint(Durations.seconds(100));
        
        // Affichage
        res.foreachRDD(rdd -> {
            System.out.println("=== Fenêtre suivante ===");
            rdd.foreach(tuple -> System.out.println(tuple._1 + " -> " + tuple._2));
        });

        res.print(); // print “debug” de Spark

        ssc.start();
        ssc.awaitTermination();
    }
}
