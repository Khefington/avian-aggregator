package io.avian.aggregator;

import io.avian.common.model.AggEvent;
import io.avian.common.model.Checklist;
import io.avian.common.model.EffortCount;
import io.avian.common.model.HistoryEvent;
import io.avian.common.model.RawEvent;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.streams.processor.api.Record;

/**
 * Adds up birding effort (checklists and minutes spent looking) per hexagon, with the same exactly-
 * once, Clear and history rules as sightings. Dividing sightings by effort gives "birds per hour of
 * looking", which stops busy birding spots near cities from looking like bird hotspots.
 */
final class EffortCountProcessor extends AbstractGenerationalCounter<EffortCount> {
  static final String COUNTS_STORE = "effort-counts";
  static final String RESET_STORE = "effort-reset-chain";
  static final String PENDING_STORE = "effort-history-pending";
  static final String AGG_SINK = "effort-agg-sink";
  static final String HISTORY_SINK = "effort-history-sink";

  static final AtomicLong COUNTED = new AtomicLong();

  EffortCountProcessor(ClearsAhead ahead) {
    super(COUNTS_STORE, RESET_STORE, PENDING_STORE, AGG_SINK, HISTORY_SINK, ahead);
  }

  /** Effort is per hexagon, not per species, so a Clear never retains it. */
  @Override
  protected String speciesOf(RawEvent event) {
    return null;
  }

  @Override
  protected String speciesOf(String key, EffortCount value) {
    return null;
  }

  @Override
  protected EffortCount carry(String key, EffortCount value, long newGen, long timestamp) {
    throw new IllegalStateException("effort is never retained");
  }

  @Override
  protected void count(Record<String, RawEvent> record, RawEvent event, long gen, long bucketMs) {
    Checklist c = event.checklist();
    if (c == null) {
      return;
    }
    String key = c.key();
    EffortCount existing = counts.get(key);
    EffortCount updated = existing == null ? EffortCount.first(c) : existing.plus(c);
    counts.put(key, updated);
    COUNTED.incrementAndGet();
    forwardTotal(key, AggEvent.effort(updated), record.timestamp());
    addHistory(HistoryEvent.effort(gen, bucketMs, c.cell(), 1, c.durationMinutes()));
  }
}
