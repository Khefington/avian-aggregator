package io.avian.view.history;

import io.avian.common.model.HistoryEvent;
import java.util.HashMap;
import java.util.Map;

/**
 * One read's worth of history records, added up in memory before they are saved: 10-second buckets
 * add up per key, carried totals replace each other (the last one wins), and for a Clear the
 * earliest time is kept.
 */
final class HistoryBatch {
  /**
   * For each sightings key: [sightings, birds], plus the key's parts [generation, bucket, hexagon,
   * species].
   */
  final Map<String, long[]> sightings = new HashMap<>();
  final Map<String, String[]> sightingIds = new HashMap<>();
  /**
   * For each effort key: [checklists, minutes], plus the key's parts [generation, bucket, hexagon].
   */
  final Map<String, long[]> effort = new HashMap<>();
  final Map<String, String[]> effortIds = new HashMap<>();
  final Map<Long, Long> resets = new HashMap<>();
  final Map<String, HistoryEvent> carry = new HashMap<>();

  /** Adds one record; buckets older than cutoff are skipped. */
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
