package io.avian.ingest.scenario;

import io.avian.common.sim.ChecklistRow;
import io.avian.common.sim.ExpectedCounts;
import io.avian.common.sim.FixRow;
import io.avian.common.sim.SightingRow;
import java.util.List;

/**
 * One tick's worth of generated data.
 *
 * @param sightingChecklist the checklist id of each sighting, by index
 */
record ScenarioBatch(List<SightingRow> sightings, List<String> sightingChecklist,
    List<ChecklistRow> checklists, List<FixRow> fixes) {

  /** Adds everything in this batch to an oracle. */
  void recordInto(ExpectedCounts oracle) {
    checklists.forEach(oracle::addChecklist);
    sightings.forEach(oracle::addSighting);
    fixes.forEach(oracle::addFix);
  }

  boolean isEmpty() {
    return sightings.isEmpty() && checklists.isEmpty() && fixes.isEmpty();
  }
}
