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
import io.avian.common.model.ResetChain;
import java.util.function.Supplier;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.state.Stores;

/**
 * Wires up the counting: which topics are read, which counter handles each, and where results go.
 * Sightings and effort each feed two sinks (output topics) (current totals and history); tracks and
 * zones only have current totals.
 *
 * The busiest state stores are cached: several updates to the same key between two commits are
 * saved to disk once, not once per record.
 */
public final class AggregatorTopology {
  private AggregatorTopology() {}

  /**
   * @param committedClears the clears committed so far (from avian.control), so counters can skip
   *   records a clear is about to erase; ResetChain::empty never skips
   */
  public static Topology build(Supplier<ResetChain> committedClears) {
    Topology t = new Topology();
    Deserializer<RawEvent> rawDeser = JsonSerde.of(RawEvent.class).deserializer();
    Serializer<String> keySer = Serdes.String().serializer();
    Serializer<Object> anySer = (topic, data) -> data == null ? null
        : data instanceof AggEvent a ? JsonSerde.of(AggEvent.class).serializer().serialize(topic, a)
        : JsonSerde.of(HistoryEvent.class).serializer().serialize(topic, (HistoryEvent) data);

    // Sightings: counted per hexagon and species.
    t.addSource("sightings-source", Serdes.String().deserializer(), rawDeser, Topics.RAW);
    t.addProcessor("sightings-counter",
        () -> new SightingCountProcessor(new ClearsAhead(committedClears)), "sightings-source");
    t.addStateStore(Stores.keyValueStoreBuilder(
            Stores.persistentKeyValueStore(SightingCountProcessor.COUNTS_STORE),
            Serdes.String(), JsonSerde.of(CellCount.class)).withCachingEnabled()
            .withLoggingEnabled(ChangelogSettings.CONFIGS), "sightings-counter");
    t.addStateStore(Stores.keyValueStoreBuilder(
            Stores.persistentKeyValueStore(SightingCountProcessor.RESET_STORE),
            Serdes.String(), JsonSerde.of(ResetChain.class))
            .withLoggingEnabled(ChangelogSettings.CONFIGS), "sightings-counter");
    t.addStateStore(Stores.keyValueStoreBuilder(
            Stores.persistentKeyValueStore(SightingCountProcessor.PENDING_STORE),
            Serdes.String(), JsonSerde.of(HistoryEvent.class)).withCachingEnabled()
            .withLoggingEnabled(ChangelogSettings.CONFIGS), "sightings-counter");
    t.addSink(SightingCountProcessor.AGG_SINK, Topics.AGG, keySer, anySer, "sightings-counter");
    t.addSink(SightingCountProcessor.HISTORY_SINK, Topics.HISTORY, keySer, anySer,
        new SamePartitionAsInput(), "sightings-counter");

    // Effort: birding checklists, summed per hexagon.
    t.addSource("effort-source", Serdes.String().deserializer(), rawDeser, Topics.EFFORT_RAW);
    t.addProcessor("effort-counter",
        () -> new EffortCountProcessor(new ClearsAhead(committedClears)), "effort-source");
    t.addStateStore(Stores.keyValueStoreBuilder(
            Stores.persistentKeyValueStore(EffortCountProcessor.COUNTS_STORE),
            Serdes.String(), JsonSerde.of(EffortCount.class)).withCachingEnabled()
            .withLoggingEnabled(ChangelogSettings.CONFIGS), "effort-counter");
    t.addStateStore(Stores.keyValueStoreBuilder(
            Stores.persistentKeyValueStore(EffortCountProcessor.RESET_STORE),
            Serdes.String(), JsonSerde.of(ResetChain.class))
            .withLoggingEnabled(ChangelogSettings.CONFIGS), "effort-counter");
    t.addStateStore(Stores.keyValueStoreBuilder(
            Stores.persistentKeyValueStore(EffortCountProcessor.PENDING_STORE),
            Serdes.String(), JsonSerde.of(HistoryEvent.class)).withCachingEnabled()
            .withLoggingEnabled(ChangelogSettings.CONFIGS), "effort-counter");
    t.addSink(EffortCountProcessor.AGG_SINK, Topics.EFFORT_AGG, keySer, anySer, "effort-counter");
    t.addSink(EffortCountProcessor.HISTORY_SINK, Topics.HISTORY, keySer, anySer,
        new SamePartitionAsInput(), "effort-counter");

    // Tracks: each tagged bird's route and GPS fixes. No history, because tracks are a live layer.
    t.addSource("tracks-source", Serdes.String().deserializer(), rawDeser, Topics.TRACKS_RAW);
    t.addProcessor("track-builder", () -> new TrackProcessor(new ClearsAhead(committedClears)),
        "tracks-source");
    t.addStateStore(Stores.keyValueStoreBuilder(
            Stores.persistentKeyValueStore(TrackProcessor.TRACKS_STORE),
            Serdes.String(), JsonSerde.of(Track.class)).withCachingEnabled()
            .withLoggingEnabled(ChangelogSettings.CONFIGS), "track-builder");
    t.addStateStore(Stores.keyValueStoreBuilder(
            Stores.persistentKeyValueStore(TrackProcessor.RESET_STORE),
            Serdes.String(), JsonSerde.of(ResetChain.class))
            .withLoggingEnabled(ChangelogSettings.CONFIGS), "track-builder");
    t.addSink(TrackProcessor.AGG_SINK, Topics.TRACKS_AGG, keySer, anySer, "track-builder");

    // Zones: flyways, sanctuaries and control zones. No history, because zones are a live layer.
    t.addSource("zones-source", Serdes.String().deserializer(), rawDeser, Topics.ZONES_RAW);
    t.addProcessor("zone-keeper", () -> new ZoneProcessor(new ClearsAhead(committedClears)),
        "zones-source");
    t.addStateStore(Stores.keyValueStoreBuilder(
            Stores.persistentKeyValueStore(ZoneProcessor.ZONES_STORE),
            Serdes.String(), JsonSerde.of(Zone.class))
            .withLoggingEnabled(ChangelogSettings.CONFIGS), "zone-keeper");
    t.addStateStore(Stores.keyValueStoreBuilder(
            Stores.persistentKeyValueStore(ZoneProcessor.RESET_STORE),
            Serdes.String(), JsonSerde.of(ResetChain.class))
            .withLoggingEnabled(ChangelogSettings.CONFIGS), "zone-keeper");
    t.addSink(ZoneProcessor.AGG_SINK, Topics.ZONES_AGG, keySer, anySer, "zone-keeper");
    return t;
  }
}
