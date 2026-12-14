package io.avian.common.sim;

/**
 * The center line of one flyway (a main bird migration path), north to south, as {latitude,
 * longitude} points. Simplified for the demo.
 */
public record FlywayRoute(String flyway, double[][] points) {}
