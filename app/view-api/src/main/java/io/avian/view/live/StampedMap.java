package io.avian.view.live;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

/**
 * One kind of total a view shows (sighting counts, effort, tracks or zones), with the generation
 * each was counted in, so a Clear can hide out-of-date totals straight away (see ClearFilter).
 * Keys that change are remembered until the next broadcast picks them up.
 *
 * Changes come from the record reader and from a newly committed Clear; AggregateView makes sure
 * only one of those runs at a time. Readers (the page, broadcasts) can read at any time.
 *
 * @param <V> the kind of total
 */
final class StampedMap<V> {
  private final Map<String, V> values = new ConcurrentHashMap<>();
  private final Map<String, Long> generations = new ConcurrentHashMap<>();
  private final DirtyKeys dirty = new DirtyKeys();
  private final Function<V, String> speciesOf;

  /** @param speciesOf the species a total belongs to, or null for totals that have none */
  StampedMap(Function<V, String> speciesOf) {
    this.speciesOf = speciesOf;
  }

  /**
   * Stores a key's new total. If the filter hides it, the key is removed instead: the newest total
   * for a key decides whether it is shown.
   */
  void put(String key, V value, Long generation, ClearFilter filter) {
    if (filter.shows(generation, speciesOf.apply(value))) {
      values.put(key, value);
      generations.put(key, generation == null ? filter.startGen() : generation);
      dirty.add(key);
    } else {
      remove(key);
    }
  }

  /** Removes a key (an empty record, a tombstone, or a hidden total). */
  void remove(String key) {
    generations.remove(key);
    if (values.remove(key) != null) {
      dirty.add(key);
    }
  }

  /** Removes every total the filter now hides, and returns how many there were. */
  int purge(ClearFilter filter) {
    int removed = 0;
    for (Map.Entry<String, Long> e : generations.entrySet()) {
      V value = values.get(e.getKey());
      if (value != null && !filter.shows(e.getValue(), speciesOf.apply(value))) {
        remove(e.getKey());
        removed++;
      }
    }
    return removed;
  }

  Collection<V> values() {
    return values.values();
  }

  V get(String key) {
    return values.get(key);
  }

  /** Removes and returns the keys changed since the last call. */
  List<String> drainDirty() {
    return dirty.drain();
  }
}
