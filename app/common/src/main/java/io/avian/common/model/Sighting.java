package io.avian.common.model;

/**
 * One sighting that passed the checks, as sent on avian.sightings.raw.
 *
 * @param sightingId the id from the file, or one made from the file and line if it has none
 * @param species the tidied species name, for example "Northern Cardinal"
 * @param latitude where (GPS latitude)
 * @param longitude where (GPS longitude)
 * @param observedAtMs when the birds were seen (ms since 1970)
 * @param count how many birds: a flock of 12 geese is 1 sighting of 12 birds
 * @param observerId who saw them (optional)
 * @param cell the hexagon the sighting is in, worked out when it is read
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

  /**
   * The key that picks the partition: everything with the same key goes down the same partition.
   */
  public String key() {
    return AggKey.of(cell, species);
  }
}
