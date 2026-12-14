package io.avian.common.model;

/**
 * What an aggregate message holds: sighting totals (COUNT), effort totals, a Clear finished
 * (RESET), a track, or a zone.
 */
public enum AggEventType {
  COUNT,
  EFFORT,
  RESET,
  TRACK,
  ZONE
}
