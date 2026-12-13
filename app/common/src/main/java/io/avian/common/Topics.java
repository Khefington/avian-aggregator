package io.avian.common;

/**
 * Topic names shared by every service. Kept in one place so a rename can't drift between services.
 */
public final class Topics {
  public static final String RAW = "avian.sightings.raw";
  public static final String AGG = "avian.sightings.agg";
  public static final String INGEST_LEDGER = "avian.ingest.ledger";
  public static final String CONTROL = "avian.control";
  public static final String CONTROL_RESET_KEY = "reset";

  /** Key for one reset on {@link #CONTROL}. */
  public static String controlResetKey(long resetId) {
    return CONTROL_RESET_KEY + "|" + resetId;
  }

  /** True for reset records on {@link #CONTROL}, old single-key or per-reset. */
  public static boolean isControlReset(String key) {
    return key != null && (key.equals(CONTROL_RESET_KEY) || key.startsWith(CONTROL_RESET_KEY + "|"));
  }
  /** Observer effort (checklists), keyed by H3 cell. Gets RESET markers like the sightings topic. */
  public static final String EFFORT_RAW = "avian.effort.raw";
  /** Compacted: latest effort totals per H3 cell. */
  public static final String EFFORT_AGG = "avian.effort.agg";
  /** 10-second history buckets and reset markers, kept for 25 hours (one day plus slack). */
  public static final String HISTORY = "avian.history";

  /** tagged birds, keyed by tag id.*/
  public static final String TRACKS_RAW = "avian.tracks.raw";
  /** Compacted: each tagged bird's recent path*/
  public static final String TRACKS_AGG = "avian.tracks.agg";

  /** Topics that receive RESET markers: every raw input the aggregator counts. */
  public static final java.util.List<String> RESETTABLE_INPUTS =
      java.util.List.of(RAW, EFFORT_RAW, TRACKS_RAW);

  private Topics() {}
}
