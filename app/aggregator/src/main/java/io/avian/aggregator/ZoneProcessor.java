package io.avian.aggregator;

import io.avian.common.model.AggEvent;
import io.avian.common.model.RawEvent;
import io.avian.common.model.Zone;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.streams.processor.api.Record;

/**
 * The zones on the map, as the scenario player publishes them. Same exactly-once and generation
 * rules as the counters, but zones have no species, so every Clear removes all of them (a Clear
 * that keeps species included). A zone published again under the same id replaces the old one.
 */
final class ZoneProcessor extends AbstractGenerationalCounter<Zone> {
  static final String ZONES_STORE = "zones";
  static final String RESET_STORE = "zones-reset-chain";
  static final String AGG_SINK = "zones-agg-sink";

  static final AtomicLong COUNTED = new AtomicLong();

  ZoneProcessor() {
    super(ZONES_STORE, RESET_STORE, null, AGG_SINK, null);
  }

  @Override
  protected String speciesOf(RawEvent event) {
    return null;
  }

  @Override
  protected String speciesOf(String key, Zone value) {
    return null;
  }

  @Override
  protected Zone carry(String key, Zone value, long newGen, long timestamp) {
    throw new IllegalStateException("zones are never retained");
  }

  @Override
  protected void count(Record<String, RawEvent> record, RawEvent event, long gen, long bucketMs) {
    Zone z = event.zone();
    if (z == null) {
      return;
    }
    counts.put(z.zoneId(), z);
    COUNTED.incrementAndGet();
    forwardTotal(z.zoneId(), AggEvent.zone(z), record.timestamp());
  }
}
