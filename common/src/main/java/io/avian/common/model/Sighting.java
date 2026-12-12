package io.avian.common.model;

/**
 * One accepted sighting as it travels through {@code avian.sightings.raw}.
 *
 * @param sightingId id from the source file (or derived from file + line when absent)
 * @param species normalized species name, e.g. "Northern Cardinal"
 * @param latitude WGS84 latitude
 * @param longitude WGS84 longitude
 * @param observedAtMs observation time, epoch millis
 * @param count number of birds seen in this sighting (a flock of 12 geese is 1 sighting, 12 birds)
 * @param observerId optional observer id
 * @param cell H3 cell address at the configured resolution, computed at ingest
 */
public record Sighting(
    String sightingId,
    String species,
    double latitude,
    double longitude,
    long observedAtMs,
    int count,
    String observerId,
    String cell) {

  /** The partition key and aggregate key: everything with the same key lands on one partition. */
  public String key() {
    return AggKey.of(cell, species);
  }
}
