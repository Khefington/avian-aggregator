package io.avian.aggregator;

import io.avian.common.model.AggEvent;
import io.avian.common.model.RawEvent;
import io.avian.common.model.Zone;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.streams.processor.api.Record;

/**
 * Keeps the zones on the map (flyways, sanctuaries, control zones) as the scenario player publishes
 * them. Zones have no species, so every Clear removes all of them, even a Clear that retains
 * species. A zone published again with the same id replaces the old one.
 */
final class ZoneProcessor extends AbstractGenerationalCounter<Zone> {
  static final String ZONES_STORE = "zones";
  static final String RESET_STORE = "zones-reset-chain";
  static final String AGG_SINK = "zones-agg-sink";

  static final AtomicLong COUNTED = new AtomicLong();

  ZoneProcessor(ClearsAhead ahead) {
    super(ZONES_STORE, RESET_STORE, null, AGG_SINK, null, ahead);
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
