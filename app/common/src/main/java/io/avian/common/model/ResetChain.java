package io.avian.common.model;

import com.fasterxml.jackson.annotation.JsonIgnore;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * The list of Clears a lane has seen, in the order they arrived, and the one rule every service
 * uses to decide whether a report from an earlier round still counts.
 *
 * The rule: a report from an earlier round counts only if every Clear since then kept its species.
 * One Clear that kept nothing in between means it is thrown away.
 *
 * The order is the order the Clear markers arrived in, not their ids, because two views can send
 * Clears whose ids are out of order. Only the latest 500 are kept; reports from rounds older than
 * that are thrown away.
 *
 * @param markers the Clears, oldest first
 * @param truncated true once old Clears have been dropped from the start of the list
 */
public record ResetChain(List<ResetMarker> markers, boolean truncated) {
  public static final int MAX = 500;

  public ResetChain {
    markers = markers == null ? List.of() : List.copyOf(markers);
  }

  public static ResetChain empty() {
    return new ResetChain(List.of(), false);
  }

  /** The current round: the latest Clear's id, or 0 if there has never been a Clear. */
  @JsonIgnore
  public long current() {
    return markers.isEmpty() ? 0L : markers.get(markers.size() - 1).resetId();
  }

  /** A new list with this Clear added at the end (adding the same Clear twice changes nothing). */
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
   * The species every Clear since that round kept. Null if there has been no Clear since then
   * (everything counts), and an empty set if nothing survives.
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
        // a round this list doesn't know (or a newer one): never count it
        return Set.of();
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

  /** True if a report from this round and of this species may be counted now. */
  public boolean accepts(long gen, String species) {
    Set<String> s = survivingSince(gen);
    return s == null || (species != null && s.contains(species));
  }
}
