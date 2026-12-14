package io.avian.aggregator;

import io.avian.common.model.AggEvent;
import io.avian.common.model.Fix;
import io.avian.common.model.RawEvent;
import io.avian.common.model.RoutePlan;
import io.avian.common.model.Track;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.streams.processor.api.Record;

/**
 * Builds each tagged bird's track from its planned route and its GPS fixes. All of one bird's
 * records go down the same partition, in order, so a route always arrives before the fixes along
 * it. Same exactly-once and Clear rules as the counters: a Clear removes every track except those
 * of retained species.
 */
final class TrackProcessor extends AbstractGenerationalCounter<Track> {
  static final String TRACKS_STORE = "tracks";
  static final String RESET_STORE = "tracks-reset-chain";
  static final String AGG_SINK = "tracks-agg-sink";

  static final AtomicLong COUNTED = new AtomicLong();

  TrackProcessor(ClearsAhead ahead) {
    super(TRACKS_STORE, RESET_STORE, null, AGG_SINK, null, ahead);
  }

  @Override
  protected String speciesOf(RawEvent event) {
    if (event.fix() != null) {
      return event.fix().species();
    }
    return event.route() == null ? null : event.route().species();
  }

  @Override
  protected String speciesOf(String key, Track value) {
    return value == null ? null : value.species();
  }

  @Override
  protected Track carry(String key, Track value, long newGen, long timestamp) {
    // unchanged, and the views already have it: nothing to send
    return value; 
  }

  @Override
  protected void count(Record<String, RawEvent> msg, RawEvent event, long gen, long bucketMs) {
    RoutePlan plan = event.route();
    if (plan != null) {
      Track existing = counts.get(plan.tagId());
      Track updated = existing == null ? Track.planned(plan) : existing.withPlan(plan);
      counts.put(plan.tagId(), updated);
      forwardTotal(plan.tagId(), AggEvent.track(updated), msg.timestamp());
      return;
    }
    Fix f = event.fix();
    if (f == null) {
      return;
    }
    Track existing = counts.get(f.tagId());
    Track updated = existing == null ? Track.first(f) : existing.plus(f);
    counts.put(f.tagId(), updated);
    COUNTED.incrementAndGet();
    forwardTotal(f.tagId(), AggEvent.track(updated), msg.timestamp());
  }
}
