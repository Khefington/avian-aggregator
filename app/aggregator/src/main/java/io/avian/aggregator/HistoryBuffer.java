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
 * A counter's pending history: each count adds to a 10-second bucket delta (by arrival time), and
 * once a second the deltas are forwarded to {@code avian.history} and deleted. The pending store is
 * changelogged and the punctuation's output is part of the same exactly-once transaction, so after
 * a crash nothing is lost and nothing is sent twice.
 */
final class HistoryBuffer {
  private final ProcessorContext<String, Object> ctx;
  private final String historyChild;
  private final KeyValueStore<String, HistoryEvent> pending;

  /** {@code pendingStore} null: a counter that keeps no history (tracks); every call is a no-op. */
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

  /** Merge a delta into the pending bucket identified by {@code delta.key()}. */
  void add(HistoryEvent delta) {
    String key = delta.key();
    HistoryEvent existing = pending.get(key);
    pending.put(key, existing == null ? delta : merge(existing, delta));
  }

  /** Sends a record (reset or carry marker) to the history sink right away. */
  void forward(HistoryEvent e, long timestamp) {
    if (historyChild == null) {
      return;
    }
    ctx.forward(new Record<>(e.key(), e, timestamp), historyChild);
  }

  /** Sends every pending delta and deletes it. */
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
