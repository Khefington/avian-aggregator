package io.avian.common.model;

import com.fasterxml.jackson.annotation.JsonIgnore;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * The resets seen so far, in log order, and the one rule every component uses to decide whether
 * data stamped with an older generation may still be counted.
 *
 * <p><b>Rule:</b> data stamped with generation {@code g} survives to the current generation only
 * if its species is retained by <em>every</em> reset after {@code g}. A full Clear anywhere in
 * between drops it. Data without a species (observer effort) never survives a reset.
 *
 * <p>The chain is ordered by the position of the markers in the log, not by their ids (two view
 * replicas can publish resets whose ids are out of order). It keeps the last {@link #MAX} markers;
 * data older than that is dropped, which is always the safe direction.
 *
 * @param markers oldest first
 * @param truncated true once markers were dropped from the front (so generation 0 is unknown)
 */
public record ResetChain(List<ResetMarker> markers, boolean truncated) {
  public static final int MAX = 500;

  public ResetChain {
    markers = markers == null ? List.of() : List.copyOf(markers);
  }

  public static ResetChain empty() {
    return new ResetChain(List.of(), false);
  }

  /** The current generation: the latest reset's id, or 0 before any reset. */
  @JsonIgnore
  public long current() {
    return markers.isEmpty() ? 0L : markers.get(markers.size() - 1).resetId();
  }

  /** A new chain with {@code m} appended (idempotent for a marker already at the end). */
  public ResetChain append(ResetMarker m) {
    if (!markers.isEmpty() && markers.get(markers.size() - 1).resetId() == m.resetId()) {
      return this;
    }
    List<ResetMarker> next = new ArrayList<>(markers);
    next.add(m);
    boolean cut = truncated;
    while (next.size() > MAX) {
      next.remove(0);
      cut = true;
    }
    return new ResetChain(next, cut);
  }

  /**
   * Species retained by every reset after generation {@code gen}: what data stamped with
   * {@code gen} may still be counted as. Returns null when everything stamped {@code gen} is
   * current (no reset since), and an empty set when nothing survives.
   */
  public Set<String> survivingSince(long gen) {
    int start;
    if (gen == current()) {
      return null;
    }
    if (gen == 0) {
      if (truncated) {
        return Set.of();
      }
      start = 0;
    } else {
      start = -1;
      for (int i = markers.size() - 1; i >= 0; i--) {
        if (markers.get(i).resetId() == gen) {
          start = i + 1;
          break;
        }
      }
      if (start < 0) {
        return Set.of(); // unknown or newer than anything seen here: never count it
      }
    }
    Set<String> keep = null;
    for (int i = start; i < markers.size(); i++) {
      Set<String> r = markers.get(i).retained();
      if (keep == null) {
        keep = new HashSet<>(r);
      } else {
        keep.retainAll(r);
      }
      if (keep.isEmpty()) {
        return Set.of();
      }
    }
    return keep == null ? null : Set.copyOf(keep);
  }

  /** True if data with this generation and species may be counted now. */
  public boolean accepts(long gen, String species) {
    Set<String> s = survivingSince(gen);
    return s == null || (species != null && s.contains(species));
  }
}
