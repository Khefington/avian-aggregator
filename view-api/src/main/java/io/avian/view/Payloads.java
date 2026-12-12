package io.avian.view;

import com.fasterxml.jackson.annotation.JsonProperty;
import io.avian.common.model.CellCount;
import io.avian.common.model.EffortCount;
import java.util.Collection;
import java.util.List;

/** JSON shapes sent to browsers. */
public final class Payloads {
  private Payloads() {}

  public record Totals(long sightings, long birds, int keys, long checklists, long minutes) {
    static Totals of(Collection<CellCount> cells, Collection<EffortCount> effort) {
      long s = 0;
      long b = 0;
      for (CellCount c : cells) {
        s += c.sightings();
        b += c.birds();
      }
      long cl = 0;
      long m = 0;
      for (EffortCount e : effort) {
        cl += e.checklists();
        m += e.minutes();
      }
      return new Totals(s, b, cells.size(), cl, m);
    }
  }

  /** @param retainSpecies species the current Clear kept (empty: it cleared everything) */
  public record ResetStatus(long resetId, int partitionsReset, int partitionCount,
      java.util.List<String> retainSpecies) {
    @JsonProperty("complete")
    public boolean complete() {
      return resetId == 0 || partitionsReset == partitionCount;
    }
  }

  public record Snapshot(String type, long seq, long generatedAtMs, boolean caughtUp,
      ResetStatus reset, Totals totals, Collection<CellCount> cells,
      Collection<EffortCount> effort, Collection<io.avian.common.model.Track> tracks) {}

  public record Diff(String type, long seq, long generatedAtMs, ResetStatus reset, Totals totals,
      List<CellCount> upserts, List<String> deletes, List<EffortCount> effortUpserts,
      List<String> effortDeletes, List<io.avian.common.model.Track> trackUpserts,
      List<String> trackDeletes) {}

  /** The map at a past moment, from the history store. */
  public record HistoricalMap(long atMs, long generation, long currentGeneration, boolean archived,
      Long generationStartedAtMs, Totals totals, Collection<CellCount> cells,
      Collection<EffortCount> effort) {}

  public record TimelinePoint(long t, long sightings, long birds) {}

  public record ResetMark(long resetId, long atMs) {}

  /**
   * Activity across [fromMs, toMs]. With {@code fit}, fromMs is moved up to just before the first
   * activity or Clear inside the requested range, which is kept in {@code requestedFromMs}.
   */
  public record Timeline(long fromMs, long toMs, long stepMs, Long earliestMs,
      List<TimelinePoint> points, List<ResetMark> resets, boolean caughtUp,
      long requestedFromMs) {}
}
