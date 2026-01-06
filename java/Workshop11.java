package org.devoxx.spark.lab;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

public class Workshop11 {

    public static void main(String[] args) throws Exception {

        // Config Spark
        SparkConf conf = new SparkConf()
                .setAppName("Workshop11_RddToDataframe");

        SparkSession spark = SparkSession.builder()
                .config(conf)
                .getOrCreate();

        JavaSparkContext sc = new JavaSparkContext(spark.sparkContext());

        // Chemin vers ratings.txt (adapte si besoin)
        String path = "/home/user/spark-example/src/main/resources/ratings.txt";

        // 1) Charger ratings.txt en RDD<String>
        JavaRDD<String> raw = sc.textFile(path);

        // 2) Transformer en RDD<Row> (userId, movieId, rating, timestamp)
        JavaRDD<Row> rowRdd = raw.map(line -> {
            String[] parts = line.split("\\s+", 4);
            long userId    = Long.parseLong(parts[0]);
            long movieId   = Long.parseLong(parts[1]);
            int rating     = Integer.parseInt(parts[2]);
            long timestamp = Long.parseLong(parts[3]);
            return RowFactory.create(userId, movieId, rating, timestamp);
        });

        // 3) Définir le schéma explicitement
        StructType schema = new StructType(new StructField[] {
                new StructField("userId",    DataTypes.LongType,   false, Metadata.empty()),
                new StructField("movieId",   DataTypes.LongType,   false, Metadata.empty()),
                new StructField("rating",    DataTypes.IntegerType,false, Metadata.empty()),
                new StructField("timestamp", DataTypes.LongType,   false, Metadata.empty())
        });

        // 4) Créer le DataFrame
        Dataset<Row> df = spark.createDataFrame(rowRdd, schema);

        System.out.println("=== Schéma inféré (explicite en fait) ===");
        df.printSchema();
        df.show(5);

        // 5) Exposer en table SQL
        df.createOrReplaceTempView("ratings");

        // 6) maxRatings : utilisateurs ayant mis la note 5
        Dataset<Row> maxRatings = spark.sql(
                "SELECT userId, movieId, rating, timestamp " +
                "FROM ratings WHERE rating = 5"
        );

        System.out.println("=== Utilisateurs ayant mis la note 5 ===");
        maxRatings.show();

        // 7) Nombre total de ratings
        Dataset<Row> sqlCount = spark.sql("SELECT COUNT(*) AS c FROM ratings");
        long count = sqlCount.first().getLong(0);
        System.out.println("Nombre total de ratings = " + count);

        // 8) TOP 10 utilisateurs par nombre de votes
        Dataset<Row> sqlTop10 = spark.sql(
                "SELECT userId, COUNT(*) AS c " +
                "FROM ratings " +
                "GROUP BY userId " +
                "ORDER BY c DESC " +
                "LIMIT 10"
        );

        System.out.println("=== TOP 10 utilisateurs par nombre de votes ===");
        for (Row row : sqlTop10.collectAsList()) {
            long userIdVal = row.getLong(0);
            long nbVotes   = row.getLong(1);
            System.out.println("userId=" + userIdVal + " -> " + nbVotes + " votes");
        }

        spark.stop();
    }
}
