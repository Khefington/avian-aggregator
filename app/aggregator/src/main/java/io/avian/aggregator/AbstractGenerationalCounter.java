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
 * The shared counting logic behind the aggregator's counts: bird sightings and birding effort.
 * (Terms like generation, partition and tombstone are explained in docs/glossary.md.)
 *
 * Each partition keeps its own list of Clears. A record from the current generation counts unless
 * a committed Clear further down the partition will erase it anyway (see ClearsAhead). A record
 * from an earlier generation counts only if every Clear since then retained its species.
 *
 * When the Clear marker itself arrives, this class erases every total that wasn't kept (sending a
 * tombstone so the views drop it too), copies the retained totals into the new generation, and from
 * then on expects records from the new generation.
 *
 * It also feeds the 1-day history: each counted record is added to its 10-second history bucket,
 * and once a second those buckets are sent to avian.history. So there are two sinks (output
 * topics): current totals go to the aggregate sink, which the views read; the 10-second buckets and
 * Clear markers go to the history sink.
 *
 * @param <V> what is stored for each key, for example a sighting count or an effort total
 */
abstract class AbstractGenerationalCounter<V> implements Processor<String, RawEvent, String, Object> {
  private static final Logger LOG = LoggerFactory.getLogger(AbstractGenerationalCounter.class);

  static final long BUCKET_MS = 10_000;
  private static final String CHAIN = "chain";

  /**
   * How many records were thrown away because they came from before a Clear. Shown on the status
   * page.
   */
  static final AtomicLong DROPPED_PRE_RESET = new AtomicLong();
  /** How many records from before a Clear were still counted because their species was retained. */
  static final AtomicLong RETAINED_IN_FLIGHT = new AtomicLong();

  private final String countsStore;
  private final String generationStore;
  private final String pendingStore;
  private final String aggChild;
  private final String historyChild;
  private final ClearsAhead ahead;

  protected ProcessorContext<String, Object> ctx;
  protected KeyValueStore<String, V> counts;
  private KeyValueStore<String, ResetChain> generation;
  // The partition's list of Clears, kept in memory so it isn't read from disk for every record.
  private ResetChain chain;
  private int unknownGenWarnings;
  private HistoryBuffer history;

  AbstractGenerationalCounter(String countsStore, String generationStore, String pendingStore,
      String aggChild, String historyChild, ClearsAhead ahead) {
    this.ahead = ahead;
    this.countsStore = countsStore;
    this.generationStore = generationStore;
    this.pendingStore = pendingStore;
    this.aggChild = aggChild;
    this.historyChild = historyChild;
  }

  /** Sends a key's new total to the aggregate sink, stamped with the generation it belongs to. */
  protected void forwardTotal(String key, Object value, long timestamp) {
    Object stamped = value instanceof AggEvent a ? a.inGeneration(chain.current()) : value;
    ctx.forward(new Record<>(key, stamped, timestamp), aggChild);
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
    }
    if (ahead.erases(chain, speciesOf(event), msg.timestamp())) {
      return; // a committed clear further down this partition will erase it (see ClearsAhead)
    }
    if (event.resetGen() != chain.current()) {
      RETAINED_IN_FLIGHT.incrementAndGet();
    }
    count(msg, event, chain.current(), msg.timestamp() - msg.timestamp() % BUCKET_MS);
  }

  /**
   * Which species a record is about, so a Clear can decide whether to retain it. Effort records
   * have no species, so they return null and are never retained.
   */
  protected abstract String speciesOf(RawEvent event);

  /** Which species a stored total belongs to. Null means the total is never retained by a Clear. */
  protected abstract String speciesOf(String key, V value);

  /**
   * Called during a Clear for each total whose species is retained. Returns the total as it should
   * start the new generation, after sending whatever history or aggregate records that requires.
   */
  protected abstract V carry(String key, V value, long newGen, long timestamp);

  /** Adds one record to the totals, then records it in the history with addHistory. */
  protected abstract void count(Record<String, RawEvent> msg, RawEvent event, long gen,
      long bucketMs);

  /** Adds a change to its 10-second history bucket. The buckets are sent once a second. */
  protected void addHistory(HistoryEvent delta) {
    history.add(delta);
  }

  long currentGeneration() {
    return chain.current();
  }

  /**
   * Lets a subclass send its own record to the history sink, used when carrying totals into a new
   * generation.
   */
  protected void forwardHistory(HistoryEvent e, long timestamp) {
    history.forward(e, timestamp);
  }

  private void reset(Record<String, RawEvent> msg, ResetMarker marker) {
    long resetId = marker.resetId();
    if (resetId == chain.current()) {
      return;
    }
    // Buckets from the old generation belong to the old generation's history, so send them before
    // anything else.
    history.flush();
    List<KeyValue<String, V>> all = new ArrayList<>();
    try (KeyValueIterator<String, V> it = counts.all()) {
      it.forEachRemaining(all::add);
    }
    // Send the new generation's start marker first, so the history reader knows a Clear happened
    // before it sees any totals carried into the new generation.
    HistoryEvent start = HistoryEvent.reset(resetId, msg.timestamp());
    forwardHistory(start, msg.timestamp());
    chain = chain.append(marker); // first, so carried totals are stamped with the new generation
    generation.put(CHAIN, chain);
    int cleared = 0;
    int carried = 0;
    for (KeyValue<String, V> kv : all) {
      if (marker.retains(speciesOf(kv.key, kv.value))) {
        counts.put(kv.key, carry(kv.key, kv.value, resetId, msg.timestamp()));
        carried++;
      } else {
        counts.delete(kv.key);
        // an empty record tells the views to remove this key
        ctx.forward(new Record<>(kv.key, null, msg.timestamp()), aggChild);
        cleared++;
      }
    }
    int partition = ctx.recordMetadata().map(RecordMetadata::partition).orElse(-1);
    ctx.forward(new Record<>(AggEvent.resetKey(partition),
        AggEvent.reset(resetId, partition, cleared), msg.timestamp()), aggChild);
    LOG.info("{} partition {}: reset {} cleared {} key(s), kept {} of retained species {}",
        countsStore, partition, resetId, cleared, carried, marker.retainSpecies());
  }
}
