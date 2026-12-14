package io.avian.common;

import java.util.List;

/** The names of all Kafka topics, kept in one place so every service uses the same names. */
public final class Topics {
  /** Sightings as they arrive, keyed by hexagon. Receives Clear markers. */
  public static final String RAW = "avian.sightings.raw";
  /** The current sighting totals per hexagon and species (only the latest is kept). */
  public static final String AGG = "avian.sightings.agg";
  /** Which inbox files the ingest service has already read (see Ledger in docs/glossary.md). */
  public static final String INGEST_LEDGER = "avian.ingest.ledger";
  /** The list of Clears, read by every service to know the current generation. */
  public static final String CONTROL = "avian.control";
  public static final String CONTROL_RESET_KEY = "reset";

  /** The key of the record on avian.control that announces one Clear. */
  public static String controlResetKey(long resetId) {
    return CONTROL_RESET_KEY + "|" + resetId;
  }

  /**
   * True if a record on avian.control announces a Clear (either the plain key or the key followed
   * by "|id").
   */
  public static boolean isControlReset(String key) {
    return key != null && (key.equals(CONTROL_RESET_KEY) || key.startsWith(CONTROL_RESET_KEY + "|"));
  }

  /**
   * Birding effort (checklists), keyed by hexagon. Receives Clear markers like the sightings topic.
   */
  public static final String EFFORT_RAW = "avian.effort.raw";
  /** The current effort totals per hexagon (only the latest value per hexagon is kept). */
  public static final String EFFORT_AGG = "avian.effort.agg";
  /** 10-second history buckets and Clear markers, kept for 25 hours (one day plus a margin). */
  public static final String HISTORY = "avian.history";

  /** GPS fixes and planned routes of the tagged birds, keyed by tag id. */
  public static final String TRACKS_RAW = "avian.tracks.raw";
  /** Each tagged bird's current track (only the latest is kept). */
  public static final String TRACKS_AGG = "avian.tracks.agg";

  /** Zones published by the scenario player, keyed by zone id. Receives Clear markers. */
  public static final String ZONES_RAW = "avian.zones.raw";
  /** The zones currently on the map (only the latest version of each is kept). */
  public static final String ZONES_AGG = "avian.zones.agg";

  /** The latest CPU and memory sample of each service; samples are dropped after an hour. */
  public static final String METRICS = "avian.metrics";

  /** The raw topics that receive Clear markers: every input the aggregator counts. */
  public static final List<String> RESETTABLE_INPUTS =
      List.of(RAW, EFFORT_RAW, TRACKS_RAW, ZONES_RAW);

  private Topics() {}
}
