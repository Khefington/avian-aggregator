package io.avian.common.sim;

/**
 * An area where a species is common: a center, and how far (in degrees) it spreads out from there.
 */
public record Hotspot(double lat, double lon, double sigma) {}
