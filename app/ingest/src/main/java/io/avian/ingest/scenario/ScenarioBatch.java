package io.avian.ingest.scenario;

import io.avian.common.model.RoutePlan;
import io.avian.common.model.Zone;
import io.avian.common.sim.ChecklistRow;
import io.avian.common.sim.ExpectedCounts;
import io.avian.common.sim.FixRow;
import io.avian.common.sim.SightingRow;
import java.util.ArrayList;
import java.util.List;

/**
 * One step's worth of simulated records. Routes are sent before fixes, so a leg's route always
 * arrives before the leg's first fix.
 *
 * @param sightingChecklist which checklist each sighting belongs to, in the same order
 */
record ScenarioBatch(List<SightingRow> sightings, List<String> sightingChecklist,
    List<ChecklistRow> checklists, List<FixRow> fixes, List<RoutePlan> routes, List<Zone> zones) {

  /** Only routes and zones (sent again after a Clear). */
  static ScenarioBatch of(List<RoutePlan> routes, List<Zone> zones) {
    return new ScenarioBatch(List.of(), List.of(), List.of(), List.of(), routes, zones);
  }

  /** This batch plus one more zone. */
  ScenarioBatch withZone(Zone z) {
    List<Zone> more = new ArrayList<>(zones);
    more.add(z);
    return new ScenarioBatch(sightings, sightingChecklist, checklists, fixes, routes, more);
  }

  /** Adds everything in this batch to an oracle, in the order it is sent. */
  void recordInto(ExpectedCounts oracle) {
    routes.forEach(oracle::addRoute);
    zones.forEach(oracle::addZone);
    checklists.forEach(oracle::addChecklist);
    sightings.forEach(oracle::addSighting);
    fixes.forEach(oracle::addFix);
  }

  /** True if there is anything for the inbox files (FILES mode): sightings, checklists or fixes. */
  boolean hasFileData() {
    return !sightings.isEmpty() || !checklists.isEmpty() || !fixes.isEmpty();
  }

  /** Every message in the batch: sightings, checklists, fixes, routes and zones. */
  int messages() {
    return sightings.size() + checklists.size() + fixes.size() + routes.size() + zones.size();
  }

  /** The messages that become inbox file lines in FILES mode: sightings, checklists and fixes. */
  int fileMessages() {
    return sightings.size() + checklists.size() + fixes.size();
  }

  /** True if there are routes or zones, which go straight to Kafka in either mode. */
  boolean hasRoutesOrZones() {
    return !routes.isEmpty() || !zones.isEmpty();
  }
}
