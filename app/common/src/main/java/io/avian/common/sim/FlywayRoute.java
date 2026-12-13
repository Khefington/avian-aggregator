package io.avian.common.sim;

/** A flyway's center line, north to south, as {lat, lon} points. Simplified, for the demo. */
public record FlywayRoute(String flyway, double[][] points) {}
