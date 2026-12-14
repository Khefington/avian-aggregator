package io.avian.ingest.scenario;

import io.avian.common.model.RoutePlan;
import io.avian.common.model.Zone;
import io.avian.common.sim.ChecklistRow;
import io.avian.common.sim.FixRow;
import io.avian.common.sim.ScenarioModel;
import io.avian.common.sim.SightingRow;
import io.avian.common.sim.TagModel;
import io.avian.common.sim.ZoneModel;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;

/**
 * Makes one run's simulated reports: checklists with their sightings, GPS fixes, migration routes
 * and zones. Sightings are handed out in the order their checklists were made, so one checklist's
 * sightings can be split across two batches.
 */
final class ScenarioGenerator {
  private final ScenarioModel model;
  private final TagModel tagModel;
  private final ZoneModel zoneModel;
  private final Deque<SightingRow> queued = new ArrayDeque<>();
  private String queuedChecklistId;

  /**
   * @param legMs how long a migration leg lasts (the run's duration), or null for random legs
   */
  ScenarioGenerator(long seed, int tagCount, Long legMs) {
    this.model = new ScenarioModel(seed);
    this.tagModel = new TagModel(seed, tagCount, legMs);
    this.zoneModel = new ZoneModel(seed);
  }

  /**
   * After a Clear: every bird's current route and the flyways again (the other zones start over
   * later).
   */
  ScenarioBatch republish(long now) {
    return ScenarioBatch.of(tagModel.currentPlans(), zoneModel.restart(now));
  }

  /** A zone outside the schedule, for the automatic Clear's must-not-survive reports. */
  Zone extraZone(long now) {
    return zoneModel.extra(now);
  }

  /**
   * The next n sightings (plus any checklists they belong to), nFixes GPS fixes, and the routes and
   * zones due by now.
   */
  ScenarioBatch generate(int n, int nFixes, long now) {
    List<RoutePlan> routes = tagModel.advance(now);
    List<Zone> zones = zoneModel.due(now);
    List<FixRow> fixes = new ArrayList<>(nFixes);
    for (int i = 0; i < nFixes; i++) {
      fixes.add(tagModel.nextFix(now));
    }
    List<SightingRow> sightings = new ArrayList<>(n);
    List<String> sightingChecklist = new ArrayList<>(n);
    List<ChecklistRow> checklists = new ArrayList<>();
    while (sightings.size() < n) {
      if (queued.isEmpty()) {
        ChecklistRow c = model.nextChecklist(now);
        checklists.add(c);
        queued.addAll(c.sightings());
        queuedChecklistId = c.checklistId();
        continue;
      }
      sightings.add(queued.poll());
      sightingChecklist.add(queuedChecklistId);
    }
    return new ScenarioBatch(sightings, sightingChecklist, checklists, fixes, routes, zones);
  }
}
