package io.avian.view.live;

import io.avian.common.model.CellCount;
import io.avian.common.model.EffortCount;
import io.avian.common.model.Track;
import io.avian.common.model.Zone;
import io.avian.view.payload.Diff;
import io.avian.view.payload.ResetStatus;
import io.avian.view.payload.Totals;
import java.util.ArrayList;
import java.util.List;

/**
 * Turns the keys that changed into a list of changes: each key's latest value, or "removed" if it
 * is gone. Values are full totals, so a browser that misses or repeats an update still ends up
 * right.
 */
final class DiffBuilder {
  private final AggregateView view;

  DiffBuilder(AggregateView view) {
    this.view = view;
  }

  Diff build(long seq, ResetStatus status, List<String> changed, List<String> changedEffort,
      List<String> changedTracks, List<String> changedZones) {
    List<CellCount> upserts = new ArrayList<>();
    List<String> deletes = new ArrayList<>();
    for (String k : changed) {
      CellCount c = view.cell(k);
      if (c == null) {
        deletes.add(k);
      } else {
        upserts.add(c);
      }
    }
    List<EffortCount> effortUpserts = new ArrayList<>();
    List<String> effortDeletes = new ArrayList<>();
    for (String k : changedEffort) {
      EffortCount e = view.effort(k);
      if (e == null) {
        effortDeletes.add(k);
      } else {
        effortUpserts.add(e);
      }
    }
    List<Track> trackUpserts = new ArrayList<>();
    List<String> trackDeletes = new ArrayList<>();
    for (String k : changedTracks) {
      Track t = view.layers().track(k);
      if (t == null) {
        trackDeletes.add(k);
      } else {
        trackUpserts.add(t);
      }
    }
    List<Zone> zoneUpserts = new ArrayList<>();
    List<String> zoneDeletes = new ArrayList<>();
    for (String k : changedZones) {
      Zone z = view.layers().zone(k);
      if (z == null) {
        zoneDeletes.add(k);
      } else {
        zoneUpserts.add(z);
      }
    }
    return new Diff("diff", seq, System.currentTimeMillis(), status,
        Totals.of(view.cells(), view.effort()), upserts, deletes, effortUpserts, effortDeletes,
        trackUpserts, trackDeletes, zoneUpserts, zoneDeletes);
  }
}
