package io.avian.common.sim;

/** A Gaussian cloud: center and spread in degrees. */
public record Hotspot(double lat, double lon, double sigma) {}
