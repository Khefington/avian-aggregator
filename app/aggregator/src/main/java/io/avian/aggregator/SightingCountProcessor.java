package io.avian.aggregator;

import io.avian.common.model.AggEvent;
import io.avian.common.model.CellCount;
import io.avian.common.model.HistoryEvent;
import io.avian.common.model.RawEvent;
import io.avian.common.model.Sighting;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.streams.processor.api.Record;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Counts bird sightings per hexagon and species.
 *
 * Each partition has its own instance of this processor. All records for the same hexagon go down
 * the same partition, so only one counter ever touches a given total and no locking is needed. With
 * exactly-once, saving the new total, sending it on, and marking the record as read happen together
 * in one transaction.
 */
final class SightingCountProcessor extends AbstractGenerationalCounter<CellCount> {
  private static final Logger LOG = LoggerFactory.getLogger(SightingCountProcessor.class);

  static final String COUNTS_STORE = "counts";
  static final String RESET_STORE = "reset-chain";
  static final String PENDING_STORE = "history-pending";
  static final String AGG_SINK = "sightings-agg-sink";
  static final String HISTORY_SINK = "sightings-history-sink";

  static final AtomicLong COUNTED = new AtomicLong();
  private long keyMismatchWarnings;

  SightingCountProcessor(ClearsAhead ahead) {
    super(COUNTS_STORE, RESET_STORE, PENDING_STORE, AGG_SINK, HISTORY_SINK, ahead);
  }

  @Override
  protected String speciesOf(RawEvent event) {
    return event.sighting() == null ? null : event.sighting().species();
  }

  @Override
  protected String speciesOf(String key, CellCount value) {
    return value == null ? null : value.species();
  }

  @Override
  protected CellCount carry(String key, CellCount value, long newGen, long timestamp) {
    CellCount carried = value.carriedThroughClear();
    forwardTotal(key, AggEvent.count(carried), timestamp);
    forwardHistory(HistoryEvent.carry(newGen, value.cell(), value.species(), value.sightings(),
        value.birds(), timestamp), timestamp);
    return carried;
  }

  @Override
  protected void count(Record<String, RawEvent> record, RawEvent event, long gen, long bucketMs) {
    Sighting s = event.sighting();
    if (s == null) {
      return;
    }
    String key = s.key();
    if (!key.equals(record.key()) && keyMismatchWarnings++ < 10) {
      LOG.warn("Record key {} differs from h3cell|species {}; producers must key by the latter "
          + "or counts can split across partitions", record.key(), key);
    }
    CellCount existing = counts.get(key);
    CellCount updated = existing == null ? CellCount.first(s) : existing.plus(s);
    counts.put(key, updated);
    COUNTED.incrementAndGet();
    forwardTotal(key, AggEvent.count(updated), record.timestamp());
    addHistory(HistoryEvent.sightings(gen, bucketMs, s.cell(), s.species(), 1, s.count()));
  }
}
