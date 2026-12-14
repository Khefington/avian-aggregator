package io.avian.common.sim;

import java.util.List;

/** One simulated checklist and the sightings made on it, ready to write to CSV or send. */
public record ChecklistRow(String checklistId, String observerId, String lat, String lon,
    long startedAtMs, int durationMinutes, List<SightingRow> sightings) {}
