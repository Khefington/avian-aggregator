package io.avian.common.model;

/**
 * Builds the key {@code h3cell|species} used for partitioning and for the aggregate.
 *
 * <p>Why this key: Kafka hashes the key to choose a partition. Putting the H3 cell first spreads one
 * popular species (an American Robin is everywhere) across all partitions, while every record that
 * contributes to the same heat-map number still lands on the same partition, so exactly one
 * aggregator instance owns that number.
 */
public final class AggKey {
  public static final String SEPARATOR = "|";
  /** Prefix for reset notices written to the aggregate topic. Never a valid H3 address. */
  public static final String RESET_PREFIX = "__reset__";

  private AggKey() {}

  public static String of(String cell, String species) {
    return cell + SEPARATOR + species;
  }

  public static boolean isReset(String key) {
    return key != null && key.startsWith(RESET_PREFIX);
  }
}
