package io.avian.aggregator;

import io.avian.common.model.AggEvent;
import io.avian.common.model.HistoryEvent;
import io.avian.common.model.RawEvent;
import io.avian.common.model.ResetChain;
import io.avian.common.model.ResetMarker;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.processor.PunctuationType;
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
 *
 * <ul>
 *   <li><b>Reset generations.</b> Data is counted if its {@code resetGen} is the last reset this
 *       partition processed, or if its species was retained by every reset since then (see
 *       {@link ResetChain}). A RESET marker clears every key that isn't retained (tombstones
 *       downstream), carries retained keys into the new generation, and moves the partition on.
 *   <li><b>History.</b> Each count also adds to a pending 10-second bucket delta (by arrival time).
 *       Once a second the pending deltas are forwarded to {@code avian.history} and deleted. The
 *       pending store is changelogged and the punctuation's output is part of the same exactly-once
 *       transaction, so after a crash nothing is lost and nothing is sent twice.
 * </ul>
 *
 * <p>Two children (sink names are global in a topology, so each counter gets its own): the
 * aggregate sink gets current totals, the history sink gets bucket deltas and reset markers.
 *
 * @param <V> aggregate value stored per key
 */
abstract class GenerationalCounter<V> implements Processor<String, RawEvent, String, Object> {
  private static final Logger LOG = LoggerFactory.getLogger(GenerationalCounter.class);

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
  private ResetChain chain; // cached copy of the store entry
  private int unknownGenWarnings;
  private KeyValueStore<String, HistoryEvent> pending;

  GenerationalCounter(String countsStore, String generationStore, String pendingStore,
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
    if (pendingStore != null) {
      this.pending = context.getStateStore(pendingStore);
      context.schedule(Duration.ofSeconds(1), PunctuationType.WALL_CLOCK_TIME, t -> flushHistory());
    }
  }

  @Override
  public void process(Record<String, RawEvent> record) {
    RawEvent event = record.value();
    if (event == null || event.type() == null) {
      return;
    }
    if (event.type() == RawEvent.Type.RESET) {
      reset(record, event.reset());
      return;
    }
    if (event.resetGen() != chain.current()) {
      if (!chain.accepts(event.resetGen(), speciesOf(event))) {
        if (chain.markers().isEmpty() && event.resetGen() != 0 && unknownGenWarnings++ < 3) {
          LOG.warn("{}: data stamped with reset {} but this partition has seen no reset. After "
              + "upgrading from 0.3.x, press Clear once to align generations.", countsStore,
              event.resetGen());
        }
        DROPPED_PRE_RESET.incrementAndGet();
        return;
      }
      RETAINED_IN_FLIGHT.incrementAndGet();
    }
    count(record, event, chain.current(), record.timestamp() - record.timestamp() % BUCKET_MS);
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
  protected abstract void count(Record<String, RawEvent> record, RawEvent event, long gen,
      long bucketMs);

  /** Merge a delta into the pending history bucket identified by {@code delta.key()}. */
  protected void addHistory(HistoryEvent delta) {
    String key = delta.key();
    HistoryEvent existing = pending.get(key);
    pending.put(key, existing == null ? delta : merge(existing, delta));
  }

  private static HistoryEvent merge(HistoryEvent a, HistoryEvent b) {
    return new HistoryEvent(a.type(), a.gen(), a.bucketMs(), a.cell(), a.species(),
        sum(a.sightings(), b.sightings()), sum(a.birds(), b.birds()),
        sum(a.checklists(), b.checklists()), sum(a.minutes(), b.minutes()), a.atMs());
  }

  private static Long sum(Long x, Long y) {
    return x == null && y == null ? null : (x == null ? 0 : x) + (y == null ? 0 : y);
  }

  long currentGeneration() {
    return chain.current();
  }

  /** Lets a subclass add a carry record to the history sink. */
  protected void forwardHistory(HistoryEvent e, long timestamp) {
    if (historyChild == null) {
      return;
    }
    ctx.forward(new Record<>(e.key(), e, timestamp), historyChild);
  }

  private void flushHistory() {
    if (pending == null) {
      return; // this counter keeps no history (tracks)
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

  private void reset(Record<String, RawEvent> record, ResetMarker marker) {
    long resetId = marker.resetId();
    if (resetId == chain.current()) {
      return; // already applied (the marker is idempotent)
    }
    flushHistory(); // deltas of the old generation belong to its history: send them first
    List<KeyValue<String, V>> all = new ArrayList<>();
    try (KeyValueIterator<String, V> it = counts.all()) {
      it.forEachRemaining(all::add);
    }
    // The new generation's start marker goes first, so history readers see it before any carry.
    HistoryEvent start = HistoryEvent.reset(resetId, record.timestamp());
    forwardHistory(start, record.timestamp());
    int cleared = 0;
    int carried = 0;
    for (KeyValue<String, V> kv : all) {
      if (marker.retains(speciesOf(kv.key, kv.value))) {
        counts.put(kv.key, carry(kv.key, kv.value, resetId, record.timestamp()));
        carried++;
      } else {
        counts.delete(kv.key);
        ctx.forward(new Record<>(kv.key, null, record.timestamp()), aggChild); // tombstone
        cleared++;
      }
    }
    chain = chain.append(marker);
    generation.put(CHAIN, chain);
    int partition = ctx.recordMetadata().map(RecordMetadata::partition).orElse(-1);
    ctx.forward(new Record<>(AggEvent.resetKey(partition),
        AggEvent.reset(resetId, partition, cleared), record.timestamp()), aggChild);
    LOG.info("{} partition {}: reset {} cleared {} key(s), kept {} of retained species {}",
        countsStore, partition, resetId, cleared, carried, marker.retainSpecies());
  }
}
