package org.devoxx.spark.lab;

import java.io.Serializable;

public class UserStats implements Serializable {

    // On les met en public car tes Workshop accèdent directement à s.count, s.min, etc.
    public int min;
    public int max;
    public long sum;
    public long count;

    // Constructeur par défaut
    public UserStats() {
        this.min = Integer.MAX_VALUE;
        this.max = Integer.MIN_VALUE;
        this.sum = 0L;
        this.count = 0L;
    }

    // Constructeur complet
    public UserStats(int min, int max, long sum, long count) {
        this.min = min;
        this.max = max;
        this.sum = sum;
        this.count = count;
    }

    // ✅ Ce constructeur correspond à new UserStats(Integer)
    public UserStats(int rating) {
        this.min = rating;
        this.max = rating;
        this.sum = rating;
        this.count = 1;
    }

    // Fabrique à partir d’une note (optionnel, mais pratique)
    public static UserStats fromRating(int rating) {
        return new UserStats(rating);
    }

    // Ajoute une note dans ces stats
    public void addRating(int rating) {
        if (rating < min) min = rating;
        if (rating > max) max = rating;
        sum += rating;
        count++;
    }

    // ✅ Pour coller à acc.add(Integer) ou acc.add(int)
    public void add(int rating) {
        addRating(rating);
    }

    public void add(Integer rating) {
        if (rating != null) {
            addRating(rating);
        }
    }

    // Fusion de deux UserStats (utile pour reduceByKey, etc.)
    public UserStats merge(UserStats other) {
        if (other == null || other.count == 0) {
            return this;
        }
        if (this.count == 0) {
            return other;
        }

        int newMin = Math.min(this.min, other.min);
        int newMax = Math.max(this.max, other.max);
        long newSum = this.sum + other.sum;
        long newCount = this.count + other.count;

        return new UserStats(newMin, newMax, newSum, newCount);
    }

    // Moyenne
    public double getMean() {
        return (count == 0) ? 0.0 : (sum * 1.0 / count);
    }

    // ✅ Pour coller à s.mean()
    public double mean() {
        return getMean();
    }

    @Override
    public String toString() {
        return "UserStats{" +
                "min=" + min +
                ", max=" + max +
                ", sum=" + sum +
                ", count=" + count +
                ", mean=" + getMean() +
                '}';
    }
}
