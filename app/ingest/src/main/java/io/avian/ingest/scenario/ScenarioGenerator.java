package io.avian.ingest.scenario;

import io.avian.common.sim.ChecklistRow;
import io.avian.common.sim.FixRow;
import io.avian.common.sim.ScenarioModel;
import io.avian.common.sim.SightingRow;
import io.avian.common.sim.TagModel;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;

/**
 * One run's data: checklists with their sightings, and GPS fixes. Sightings are handed out in the
 * order their checklists were generated, so a batch boundary can fall inside a checklist.
 */
final class ScenarioGenerator {
  private final ScenarioModel model;
  private final TagModel tagModel;
  private final Deque<SightingRow> queued = new ArrayDeque<>();
  private String queuedChecklistId;

  ScenarioGenerator(long seed, int tagCount) {
    this.model = new ScenarioModel(seed);
    this.tagModel = new TagModel(seed, tagCount);
  }

  /** The next {@code n} sightings (plus any checklists started for them) and {@code nFixes} fixes. */
  ScenarioBatch generate(int n, int nFixes, long now) {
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
    return new ScenarioBatch(sightings, sightingChecklist, checklists, fixes);
  }
}
