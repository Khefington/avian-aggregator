package io.avian.common.sim;

import java.util.List;

/** One checklist row plus the sightings made on it. */
public record ChecklistRow(String checklistId, String observerId, String lat, String lon,
    long startedAtMs, int durationMinutes, List<SightingRow> sightings) {}
