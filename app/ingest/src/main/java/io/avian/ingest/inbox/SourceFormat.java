package io.avian.ingest.inbox;

/** The kinds of file the inbox can read: sightings, checklists (effort) and GPS telemetry. */
public enum SourceFormat {
  SIGHTINGS_CSV,
  CHECKLISTS_CSV,
  TELEMETRY_CSV
}
