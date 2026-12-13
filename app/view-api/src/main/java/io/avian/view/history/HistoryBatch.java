package io.avian.view.history;

import io.avian.common.model.HistoryEvent;
import java.util.HashMap;
import java.util.Map;

/**
 * One poll's history records, summed in memory before they touch the database: bucket deltas add
 * up per key, carry records are absolute (the last one per key wins), and a Clear keeps its
 * earliest time.
 */
final class HistoryBatch {
  /** Per sightings key: [sightings, birds], and the key's columns [gen, bucket, cell, species]. */
  final Map<String, long[]> sightings = new HashMap<>();
  final Map<String, String[]> sightingIds = new HashMap<>();
  /** Per effort key: [checklists, minutes], and the key's columns [gen, bucket, cell]. */
  final Map<String, long[]> effort = new HashMap<>();
  final Map<String, String[]> effortIds = new HashMap<>();
  final Map<Long, Long> resets = new HashMap<>();
  final Map<String, HistoryEvent> carry = new HashMap<>();

  /** Adds one record; buckets older than {@code cutoff} are skipped. */
  void add(HistoryEvent e, long cutoff) {
    switch (e.type()) {
      case RESET -> resets.merge(e.gen(), e.atMs(), Math::min);
      case CARRY -> carry.put(e.key(), e);
      case SIGHTINGS -> {
        if (e.bucketMs() < cutoff) {
          return;
        }
        String k = e.key();
        long[] v = sightings.computeIfAbsent(k, x -> new long[2]);
        v[0] += e.sightings();
        v[1] += e.birds();
        sightingIds.putIfAbsent(k, new String[] {String.valueOf(e.gen()),
            String.valueOf(e.bucketMs()), e.cell(), e.species()});
      }
      case EFFORT -> {
        if (e.bucketMs() < cutoff) {
          return;
        }
        String k = e.key();
        long[] v = effort.computeIfAbsent(k, x -> new long[2]);
        v[0] += e.checklists();
        v[1] += e.minutes();
        effortIds.putIfAbsent(k, new String[] {String.valueOf(e.gen()),
            String.valueOf(e.bucketMs()), e.cell()});
      }
      default -> { }
    }
  }
}
