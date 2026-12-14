package io.avian.aggregator;

import io.avian.common.model.ResetChain;
import io.avian.common.model.ResetMarker;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/**
 * Lets a counter skip records that a committed clear is certain to erase, so a busy partition
 * reaches the clear marker in the time it takes to read its backlog rather than to count it.
 *
 * A clear is committed in one transaction: its record on avian.control and its clear marker in
 * every partition. So when the aggregator's ControlFollower sees a clear that this partition hasn't
 * applied yet, that clear's marker is already further down this partition, and when it arrives it
 * removes every total whose species the clear doesn't retain. Counting such a record first would
 * only be undone. Retained species are still counted, so the totals carried into the new
 * generation are the same either way. Skipped records also stay out of the old generation's
 * history: they were still waiting in Kafka when the clear was pressed, so no one saw them.
 *
 * Safety check: a clear can only be ahead of a record if it was requested after the record was
 * produced (clear id, which is its request time, later than the record's timestamp). A clear whose
 * marker is behind the record, or has expired from the topic, never causes a skip. If two clocks
 * disagree, the cost is only a record counted that could have been skipped.
 */
final class ClearsAhead {
  /** Records skipped because a committed clear was going to erase them. Shown on the status page. */
  static final AtomicLong SKIPPED = new AtomicLong();

  private final Supplier<ResetChain> committed;
  // The unapplied clears, worked out again only when either list of clears changes.
  private ResetChain seenCommitted;
  private ResetChain seenPartition;
  private List<ResetMarker> unapplied = List.of();

  ClearsAhead(Supplier<ResetChain> committed) {
    this.committed = committed;
  }

  /**
   * True, and counted in SKIPPED, if a committed clear not yet applied in this partition, and
   * requested after the record was produced, will erase this species' data (null: no species).
   */
  boolean erases(ResetChain partition, String species, long recordTimestamp) {
    for (ResetMarker clear : unappliedIn(partition)) {
      boolean retained = species != null && clear.retainSpecies() != null
          && clear.retainSpecies().contains(species);
      if (clear.resetId() > recordTimestamp && !retained) {
        SKIPPED.incrementAndGet();
        return true;
      }
    }
    return false;
  }

  private List<ResetMarker> unappliedIn(ResetChain partition) {
    ResetChain all = committed.get();
    if (all != seenCommitted || partition != seenPartition) {
      Set<Long> applied = new HashSet<>();
      partition.markers().forEach(m -> applied.add(m.resetId()));
      List<ResetMarker> out = new ArrayList<>();
      for (ResetMarker m : all.markers()) {
        if (!applied.contains(m.resetId())) {
          out.add(m);
        }
      }
      seenCommitted = all;
      seenPartition = partition;
      unapplied = out;
    }
    return unapplied;
  }
}
