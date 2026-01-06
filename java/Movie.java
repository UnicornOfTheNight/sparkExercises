package org.devoxx.spark.lab;

import java.io.Serializable;

public class Movie implements Serializable {
    private Long movieId;
    private String name;

    public Movie(Long movieId, String name) {
        this.movieId = movieId;
        this.name = name;
    }

    public Long getMovieId() { return movieId; }
    public String getName()  { return name; }
}
