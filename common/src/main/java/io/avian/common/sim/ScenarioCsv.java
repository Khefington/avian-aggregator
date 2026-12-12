package io.avian.common.sim;

import java.time.Instant;

/** CSV lines for the inbox formats. One place, so the file writer and the docs can't drift. */
public final class ScenarioCsv {
  public static final String SIGHTINGS_HEADER =
      "sighting_id,species,latitude,longitude,observed_at,count,observer_id,checklist_id\n";
  public static final String CHECKLISTS_HEADER =
      "checklist_id,observer_id,latitude,longitude,started_at,duration_minutes\n";

  public static final String TELEMETRY_HEADER = "tag_id,species,latitude,longitude,timestamp\n";

  private ScenarioCsv() {}

  public static String fix(TagModel.FixRow f) {
    return f.tagId() + ",\"" + f.species() + "\"," + f.lat() + "," + f.lon() + ","
        + Instant.ofEpochMilli(f.fixedAtMs()) + "\n";
  }

  public static String sighting(ScenarioModel.SightingRow s, String checklistId) {
    return s.sightingId() + ",\"" + s.speciesText() + "\"," + s.lat() + "," + s.lon() + ","
        + Instant.ofEpochMilli(s.observedAtMs()) + "," + s.count() + "," + s.observerId() + ","
        + checklistId + "\n";
  }

  public static String checklist(ScenarioModel.ChecklistRow c) {
    return c.checklistId() + "," + c.observerId() + "," + c.lat() + "," + c.lon() + ","
        + Instant.ofEpochMilli(c.startedAtMs()) + "," + c.durationMinutes() + "\n";
  }
}
