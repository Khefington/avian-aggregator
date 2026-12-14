package io.avian.common.model;

/**
 * Builds the keys for sighting totals. Kafka picks a partition from the key. Putting the hexagon
 * first spreads a popular species across all partitions, while every record that adds to the same
 * total on the map still goes down the same partition, so exactly one aggregator owns each total.
 */
public final class AggKey {
  public static final String SEPARATOR = "|";
  /** Start of the key used for "Clear finished" records. It can never be a real hexagon. */
  public static final String RESET_PREFIX = "__reset__";

  private AggKey() {}

  public static String of(String cell, String species) {
    return cell + SEPARATOR + species;
  }

  public static boolean isReset(String key) {
    return key != null && key.startsWith(RESET_PREFIX);
  }
}
