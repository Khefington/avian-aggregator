package io.avian.common.sim;

/** One city the simulated birders live around, with how much of the birding it gets. */
public record BirderCity(double lat, double lon, double weight) {}
