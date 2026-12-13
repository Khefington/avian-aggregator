package io.avian.aggregator;

import io.avian.common.model.AggEvent;
import io.avian.common.model.HistoryEvent;
import io.avian.common.model.RawEvent;
import io.avian.common.model.RawEventType;
import io.avian.common.model.ResetChain;
import io.avian.common.model.ResetMarker;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.processor.api.RecordMetadata;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.KeyValueStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Shared machinery for anything the aggregator counts (sightings, effort):
 * Reset generations. Data is counted if its resetGen is the last reset this
 *       partition processed, or if its species was retained by every reset.
 * A RESET marker clears every key that isn't retained (tombstones
 *       downstream), carries retained keys into the new generation, and moves the partition on.
 * History. Each count also adds to a pending 10-second bucket delta, sent to
 *       avian.history once a second.
 *
 * aggregate sink gets current totals, the history sink gets bucket deltas and reset markers.
 *
 * @param <V> aggregate value stored per key
 */
abstract class AbstractGenerationalCounter<V> implements Processor<String, RawEvent, String, Object> {
  private static final Logger LOG = LoggerFactory.getLogger(AbstractGenerationalCounter.class);

  static final long BUCKET_MS = 10_000;
  private static final String CHAIN = "chain";

  /** Data dropped because it was accepted before the partition's latest reset. */
  static final AtomicLong DROPPED_PRE_RESET = new AtomicLong();
  /** Data stamped before a reset but counted anyway because its species was retained. */
  static final AtomicLong RETAINED_IN_FLIGHT = new AtomicLong();

  private final String countsStore;
  private final String generationStore;
  private final String pendingStore;
  private final String aggChild;
  private final String historyChild;

  protected ProcessorContext<String, Object> ctx;
  protected KeyValueStore<String, V> counts;
  private KeyValueStore<String, ResetChain> generation;
  // cached copy of the store entry
  private ResetChain chain;
  private int unknownGenWarnings;
  private HistoryBuffer history;

  AbstractGenerationalCounter(String countsStore, String generationStore, String pendingStore,
      String aggChild, String historyChild) {
    this.countsStore = countsStore;
    this.generationStore = generationStore;
    this.pendingStore = pendingStore;
    this.aggChild = aggChild;
    this.historyChild = historyChild;
  }

  /** Forward the latest total for a key to the aggregate topic. */
  protected void forwardTotal(String key, Object value, long timestamp) {
    ctx.forward(new Record<>(key, value, timestamp), aggChild);
  }

  @Override
  public void init(ProcessorContext<String, Object> context) {
    this.ctx = context;
    this.counts = context.getStateStore(countsStore);
    this.generation = context.getStateStore(generationStore);
    ResetChain stored = generation.get(CHAIN);
    this.chain = stored == null ? ResetChain.empty() : stored;
    this.history = new HistoryBuffer(context, pendingStore, historyChild);
  }

  @Override
  public void process(Record<String, RawEvent> msg) {
    RawEvent event = msg.value();
    if (event == null || event.type() == null) {
      return;
    }
    if (event.type() == RawEventType.RESET) {
      reset(msg, event.reset());
      return;
    }
    if (event.resetGen() != chain.current()) {
      if (!chain.accepts(event.resetGen(), speciesOf(event))) {
        if (chain.markers().isEmpty() && event.resetGen() != 0 && unknownGenWarnings < 3) {
          unknownGenWarnings++; // warn at most 3 times per processor, not once per record
          LOG.warn("{}: data stamped with reset {} but this partition has seen no reset.",
              countsStore,
              event.resetGen());
        }
        DROPPED_PRE_RESET.incrementAndGet();
        return;
      }
      RETAINED_IN_FLIGHT.incrementAndGet();
    }
    count(msg, event, chain.current(), msg.timestamp() - msg.timestamp() % BUCKET_MS);
  }

  /** The species a data record belongs to, for retain decisions; null if it has none (effort). */
  protected abstract String speciesOf(RawEvent event);

  /** The species a stored key/value belongs to; null means it is never retained. */
  protected abstract String speciesOf(String key, V value);

  /**
   * Called on a reset for each key whose species is retained: returns the value as carried into the
   * new generation, after forwarding whatever history/aggregate records that needs.
   */
  protected abstract V carry(String key, V value, long newGen, long timestamp);

  /** Update totals for one data record and call {@link #addHistory}. */
  protected abstract void count(Record<String, RawEvent> msg, RawEvent event, long gen,
      long bucketMs);

  /** Merge a delta into the pending history bucket identified by {@code delta.key()}. */
  protected void addHistory(HistoryEvent delta) {
    history.add(delta);
  }

  long currentGeneration() {
    return chain.current();
  }

  /** Lets a subclass add a carry record to the history sink. */
  protected void forwardHistory(HistoryEvent e, long timestamp) {
    history.forward(e, timestamp);
  }

  private void reset(Record<String, RawEvent> msg, ResetMarker marker) {
    long resetId = marker.resetId();
    if (resetId == chain.current()) {
      return;
    }
    // deltas of the old generation belong to its history: send them first
    history.flush();
    List<KeyValue<String, V>> all = new ArrayList<>();
    try (KeyValueIterator<String, V> it = counts.all()) {
      it.forEachRemaining(all::add);
    }
    // The new generation's start marker goes first, so history readers see it before any carry.
    HistoryEvent start = HistoryEvent.reset(resetId, msg.timestamp());
    forwardHistory(start, msg.timestamp());
    int cleared = 0;
    int carried = 0;
    for (KeyValue<String, V> kv : all) {
      if (marker.retains(speciesOf(kv.key, kv.value))) {
        counts.put(kv.key, carry(kv.key, kv.value, resetId, msg.timestamp()));
        carried++;
      } else {
        counts.delete(kv.key);
        ctx.forward(new Record<>(kv.key, null, msg.timestamp()), aggChild); // tombstone
        cleared++;
      }
    }
    chain = chain.append(marker);
    generation.put(CHAIN, chain);
    int partition = ctx.recordMetadata().map(RecordMetadata::partition).orElse(-1);
    ctx.forward(new Record<>(AggEvent.resetKey(partition),
        AggEvent.reset(resetId, partition, cleared), msg.timestamp()), aggChild);
    LOG.info("{} partition {}: reset {} cleared {} key(s), kept {} of retained species {}",
        countsStore, partition, resetId, cleared, carried, marker.retainSpecies());
  }
}
