package io.avian.ingest.scenario;

import io.avian.common.geo.H3Cells;
import io.avian.common.model.ResetChain;
import io.avian.common.model.ResetMarker;
import io.avian.common.sim.ExpectedCounts;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The answer key for a run, built as the run sends: reports from before the automatic Clear and
 * reports from after it. The map must end up as "everything after, plus everything of a kept
 * species", with effort only from after. It assumes the run started from an empty map; a Clear by
 * anyone else during the run makes the key invalid.
 */
final class ScenarioOracle {
  private static final Logger LOG = LoggerFactory.getLogger(ScenarioRunner.class);

  private final H3Cells cells;
  private ExpectedCounts before;
  private ExpectedCounts after;
  private volatile boolean valid = true;
  private String note;

  ScenarioOracle(H3Cells cells) {
    this.cells = cells;
  }

  /** Starts a new run's answer key. */
  void reset() {
    before = new ExpectedCounts(cells);
    after = new ExpectedCounts(cells);
    valid = true;
    note = null;
  }

  void record(ScenarioBatch b, boolean afterReset) {
    b.recordInto(afterReset ? after : before);
  }

  boolean valid() {
    return valid;
  }

  String note() {
    return note;
  }

  /**
   * A Clear by someone else during the run means the map no longer starts where the key did. Judged
   * by when the Clear was requested (its id), so a Clear made just before the run, which this
   * program only notices after the start, doesn't count.
   */
  void check(ResetChain chain, Long startedAtMs, Long ourResetId) {
    if (!valid) {
      return;
    }
    long startedAt = startedAtMs == null ? Long.MAX_VALUE : startedAtMs;
    for (ResetMarker m : chain.markers()) {
      if (m.resetId() >= startedAt && (ourResetId == null || m.resetId() != ourResetId)) {
        valid = false;
        note = "another Clear (" + m.resetId() + ") was made during the run";
        LOG.warn("Scenario oracle invalid: {}", note);
        return;
      }
    }
  }

  /** The expected map as JSON, for GET /api/scenario/expected. */
  Map<String, Object> expected(Long autoResetId, Set<String> retain, boolean running) {
    ExpectedCounts b = before;
    ExpectedCounts a = after;
    Map<String, Object> out = new LinkedHashMap<>();
    if (b == null) {
      out.put("valid", false);
      out.put("note", "no run yet");
      return out;
    }
    ExpectedCounts exp;
    if (autoResetId == null) {
      exp = ExpectedCounts.sum(cells, b);
    } else {
      exp = ExpectedCounts.sum(cells, a);
      exp.addSightingsOf(b, retain);
    }
    out.put("valid", valid);
    out.put("note", note);
    out.put("running", running);
    out.put("autoResetId", autoResetId);
    out.put("retainSpecies", List.copyOf(new TreeSet<>(retain)));
    out.put("beforeReset", b.toDocument().get("totals"));
    out.put("afterReset", a == null ? null : a.toDocument().get("totals"));
    out.putAll(exp.toDocument());
    return out;
  }
}
