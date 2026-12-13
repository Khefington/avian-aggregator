package io.avian.aggregator;

import io.avian.common.Topics;
import io.avian.common.model.AggEvent;
import io.avian.common.model.CellCount;
import io.avian.common.model.EffortCount;
import io.avian.common.model.HistoryEvent;
import io.avian.common.model.RawEvent;
import io.avian.common.model.ResetChain;
import io.avian.common.model.Track;
import io.avian.common.model.Zone;
import io.avian.common.serde.JsonSerde;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.state.Stores;

/**
 * Four independent sub-topologies, all partition-local (no repartitioning):
 *
 * <pre>
 *   avian.sightings.raw (key h3cell|species) -> sightings counter -> avian.sightings.agg
 *                                                                 -> avian.history
 *   avian.effort.raw    (key h3cell)         -> effort counter    -> avian.effort.agg
 *                                                                 -> avian.history
 *   avian.tracks.raw    (key tagId)          -> track builder     -> avian.tracks.agg
 *   avian.zones.raw     (key zoneId)         -> zone keeper       -> avian.zones.agg
 * </pre>
 *
 * <p>Built with the Processor API so each counter can feed two sinks: totals and history. The
 * busy stores have caching on: repeated updates to a key between exactly-once commits become one
 * changelog write instead of one per record.
 */
public final class AggregatorTopology {
  private AggregatorTopology() {}

  public static Topology build() {
    Topology t = new Topology();
    Deserializer<RawEvent> rawDeser = JsonSerde.of(RawEvent.class).deserializer();
    Serializer<String> keySer = Serdes.String().serializer();
    Serializer<Object> anySer = (topic, data) -> data == null ? null
        : data instanceof AggEvent a ? JsonSerde.of(AggEvent.class).serializer().serialize(topic, a)
        : JsonSerde.of(HistoryEvent.class).serializer().serialize(topic, (HistoryEvent) data);

    // ---- sightings
    t.addSource("sightings-source", Serdes.String().deserializer(), rawDeser, Topics.RAW);
    t.addProcessor("sightings-counter", SightingCountProcessor::new, "sightings-source");
    t.addStateStore(Stores.keyValueStoreBuilder(
            Stores.persistentKeyValueStore(SightingCountProcessor.COUNTS_STORE),
            Serdes.String(), JsonSerde.of(CellCount.class)).withCachingEnabled(), "sightings-counter");
    t.addStateStore(Stores.keyValueStoreBuilder(
            Stores.persistentKeyValueStore(SightingCountProcessor.RESET_STORE),
            Serdes.String(), JsonSerde.of(ResetChain.class)), "sightings-counter");
    t.addStateStore(Stores.keyValueStoreBuilder(
            Stores.persistentKeyValueStore(SightingCountProcessor.PENDING_STORE),
            Serdes.String(), JsonSerde.of(HistoryEvent.class)).withCachingEnabled(), "sightings-counter");
    t.addSink(SightingCountProcessor.AGG_SINK, Topics.AGG, keySer, anySer, "sightings-counter");
    t.addSink(SightingCountProcessor.HISTORY_SINK, Topics.HISTORY, keySer, anySer,
        new SamePartitionAsInput(), "sightings-counter");

    // ---- effort
    t.addSource("effort-source", Serdes.String().deserializer(), rawDeser, Topics.EFFORT_RAW);
    t.addProcessor("effort-counter", EffortCountProcessor::new, "effort-source");
    t.addStateStore(Stores.keyValueStoreBuilder(
            Stores.persistentKeyValueStore(EffortCountProcessor.COUNTS_STORE),
            Serdes.String(), JsonSerde.of(EffortCount.class)).withCachingEnabled(), "effort-counter");
    t.addStateStore(Stores.keyValueStoreBuilder(
            Stores.persistentKeyValueStore(EffortCountProcessor.RESET_STORE),
            Serdes.String(), JsonSerde.of(ResetChain.class)), "effort-counter");
    t.addStateStore(Stores.keyValueStoreBuilder(
            Stores.persistentKeyValueStore(EffortCountProcessor.PENDING_STORE),
            Serdes.String(), JsonSerde.of(HistoryEvent.class)).withCachingEnabled(), "effort-counter");
    t.addSink(EffortCountProcessor.AGG_SINK, Topics.EFFORT_AGG, keySer, anySer, "effort-counter");
    t.addSink(EffortCountProcessor.HISTORY_SINK, Topics.HISTORY, keySer, anySer,
        new SamePartitionAsInput(), "effort-counter");

    // ---- tracks (no history: tracks are a live layer)
    t.addSource("tracks-source", Serdes.String().deserializer(), rawDeser, Topics.TRACKS_RAW);
    t.addProcessor("track-builder", TrackProcessor::new, "tracks-source");
    t.addStateStore(Stores.keyValueStoreBuilder(
            Stores.persistentKeyValueStore(TrackProcessor.TRACKS_STORE),
            Serdes.String(), JsonSerde.of(Track.class)).withCachingEnabled(), "track-builder");
    t.addStateStore(Stores.keyValueStoreBuilder(
            Stores.persistentKeyValueStore(TrackProcessor.RESET_STORE),
            Serdes.String(), JsonSerde.of(ResetChain.class)), "track-builder");
    t.addSink(TrackProcessor.AGG_SINK, Topics.TRACKS_AGG, keySer, anySer, "track-builder");

    // ---- zones (no history: zones are a live layer)
    t.addSource("zones-source", Serdes.String().deserializer(), rawDeser, Topics.ZONES_RAW);
    t.addProcessor("zone-keeper", ZoneProcessor::new, "zones-source");
    t.addStateStore(Stores.keyValueStoreBuilder(
            Stores.persistentKeyValueStore(ZoneProcessor.ZONES_STORE),
            Serdes.String(), JsonSerde.of(Zone.class)), "zone-keeper");
    t.addStateStore(Stores.keyValueStoreBuilder(
            Stores.persistentKeyValueStore(ZoneProcessor.RESET_STORE),
            Serdes.String(), JsonSerde.of(ResetChain.class)), "zone-keeper");
    t.addSink(ZoneProcessor.AGG_SINK, Topics.ZONES_AGG, keySer, anySer, "zone-keeper");
    return t;
  }
}
