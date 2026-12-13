package io.avian.aggregator;

import io.avian.common.model.AggEvent;
import io.avian.common.model.Fix;
import io.avian.common.model.RawEvent;
import io.avian.common.model.RoutePlan;
import io.avian.common.model.Track;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.streams.processor.api.Record;

/**
 * Builds each tagged bird's path from its GPS fixes and predicted routes. Keyed by tag id, so all
 * of one bird's records are on one partition and one task, in order: a route arrives before the
 * fixes of its leg. Same exactly-once, Clear and keep-species rules as the
 * counters: a Clear drops every track except those of kept species.
 */
final class TrackProcessor extends AbstractGenerationalCounter<Track> {
  static final String TRACKS_STORE = "tracks";
  static final String RESET_STORE = "tracks-reset-chain";
  static final String AGG_SINK = "tracks-agg-sink";

  static final AtomicLong COUNTED = new AtomicLong();

  TrackProcessor() {
    super(TRACKS_STORE, RESET_STORE, null, AGG_SINK, null);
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
    // unchanged, still on the aggregate topic: nothing to forward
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
