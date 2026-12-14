package io.avian.aggregator;

import io.avian.common.model.HistoryEvent;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.processor.PunctuationType;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.KeyValueStore;

/**
 * Holds a counter's history until it is sent. Each counted report adds to a running tally for its
 * 10-second time slot (by arrival time); once a second the tallies are sent to avian.history and
 * removed from here. The tallies are saved with the counts, so a crash never loses or doubles one.
 */
final class HistoryBuffer {
  private final ProcessorContext<String, Object> ctx;
  private final String historyChild;
  private final KeyValueStore<String, HistoryEvent> pending;

  /**
   * With no storage name, the counter keeps no history (tracks) and every method here does nothing.
   */
  HistoryBuffer(ProcessorContext<String, Object> ctx, String pendingStore, String historyChild) {
    this.ctx = ctx;
    this.historyChild = historyChild;
    if (pendingStore == null) {
      this.pending = null;
    } else {
      this.pending = ctx.getStateStore(pendingStore);
      ctx.schedule(Duration.ofSeconds(1), PunctuationType.WALL_CLOCK_TIME, t -> flush());
    }
  }

  /** Adds a change to the running tally for its 10-second slot. */
  void add(HistoryEvent delta) {
    String key = delta.key();
    HistoryEvent existing = pending.get(key);
    pending.put(key, existing == null ? delta : merge(existing, delta));
  }

  /** Sends one record (a Clear or carry-over marker) to the history output right away. */
  void forward(HistoryEvent e, long timestamp) {
    if (historyChild == null) {
      return;
    }
    ctx.forward(new Record<>(e.key(), e, timestamp), historyChild);
  }

  /** Sends every waiting tally to the history output and removes it. */
  void flush() {
    if (pending == null) {
      return;
    }
    List<KeyValue<String, HistoryEvent>> batch = new ArrayList<>();
    try (KeyValueIterator<String, HistoryEvent> it = pending.all()) {
      it.forEachRemaining(batch::add);
    }
    long now = System.currentTimeMillis();
    for (KeyValue<String, HistoryEvent> kv : batch) {
      ctx.forward(new Record<>(kv.key, kv.value, now), historyChild);
      pending.delete(kv.key);
    }
  }

  private static HistoryEvent merge(HistoryEvent a, HistoryEvent b) {
    return new HistoryEvent(a.type(), a.gen(), a.bucketMs(), a.cell(), a.species(),
        sum(a.sightings(), b.sightings()), sum(a.birds(), b.birds()),
        sum(a.checklists(), b.checklists()), sum(a.minutes(), b.minutes()), a.atMs());
  }

  private static Long sum(Long x, Long y) {
    return x == null && y == null ? null : (x == null ? 0 : x) + (y == null ? 0 : y);
  }
}
