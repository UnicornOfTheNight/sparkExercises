package org.devoxx.spark.lab;

import java.io.Serializable;

public class Rating implements Serializable {
    private long userId;
    private long productId;
    private double rating;
    private long timestamp;

    public Rating(long userId, long productId, double rating, long timestamp) {
        this.userId = userId;
        this.productId = productId;
        this.rating = rating;
        this.timestamp = timestamp;
    }

    public long getUserId() {
        return userId;
    }

    public long getProductId() {
        return productId;
    }

    // 👇 alias pour que Workshop6 puisse appeler getMovieId()
    public long getMovieId() {
        return productId;
    }

    public double getRating() {
        return rating;
    }

    public long getTimestamp() {
        return timestamp;
    }

    @Override
    public String toString() {
        return "Rating{" +
                "userId=" + userId +
                ", productId=" + productId +
                ", rating=" + rating +
                ", timestamp=" + timestamp +
                '}';
    }
}
