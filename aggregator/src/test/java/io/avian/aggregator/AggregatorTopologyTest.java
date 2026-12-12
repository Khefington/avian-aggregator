package io.avian.aggregator;

import static org.assertj.core.api.Assertions.assertThat;

import io.avian.common.Topics;
import io.avian.common.model.AggEvent;
import io.avian.common.model.AggKey;
import io.avian.common.model.Checklist;
import io.avian.common.model.HistoryEvent;
import io.avian.common.model.RawEvent;
import io.avian.common.model.ResetMarker;
import io.avian.common.model.Sighting;
import io.avian.common.serde.JsonSerde;
import java.nio.file.Files;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class AggregatorTopologyTest {

  private static final Instant T0 = Instant.parse("2026-11-04T12:00:00Z");

  private TopologyTestDriver driver;
  private TestInputTopic<String, RawEvent> raw;
  private TestInputTopic<String, RawEvent> effortRaw;
  private TestOutputTopic<String, AggEvent> agg;
  private TestOutputTopic<String, AggEvent> effortAgg;
  private TestOutputTopic<String, HistoryEvent> history;
  private TestInputTopic<String, RawEvent> tracksRaw;
  private TestOutputTopic<String, AggEvent> tracksAgg;

  @BeforeEach
  void setUp() throws Exception {
    Properties p = new Properties();
    p.put(StreamsConfig.APPLICATION_ID_CONFIG, "test");
    p.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
    p.put(StreamsConfig.STATE_DIR_CONFIG, Files.createTempDirectory("streams").toString());
    // Same RocksDB memory settings as production, so a broken config setter fails here first.
    p.put(StreamsConfig.ROCKSDB_CONFIG_SETTER_CLASS_CONFIG, BoundedRocksDb.class.getName());
    driver = new TopologyTestDriver(AggregatorTopology.build(), p, T0);
    var rawSer = JsonSerde.of(RawEvent.class).serializer();
    raw = driver.createInputTopic(Topics.RAW, Serdes.String().serializer(), rawSer, T0,
        Duration.ofMillis(1));
    effortRaw = driver.createInputTopic(Topics.EFFORT_RAW, Serdes.String().serializer(), rawSer,
        T0, Duration.ofMillis(1));
    var aggDeser = JsonSerde.of(AggEvent.class).deserializer();
    agg = driver.createOutputTopic(Topics.AGG, Serdes.String().deserializer(), aggDeser);
    effortAgg = driver.createOutputTopic(Topics.EFFORT_AGG, Serdes.String().deserializer(),
        aggDeser);
    history = driver.createOutputTopic(Topics.HISTORY, Serdes.String().deserializer(),
        JsonSerde.of(HistoryEvent.class).deserializer());
    tracksRaw = driver.createInputTopic(Topics.TRACKS_RAW, Serdes.String().serializer(), rawSer, T0,
        Duration.ofMillis(1));
    tracksAgg = driver.createOutputTopic(Topics.TRACKS_AGG, Serdes.String().deserializer(),
        aggDeser);
  }

  @AfterEach
  void tearDown() {
    driver.close();
  }

  private static Sighting sighting(String cell, String species, int birds) {
    return new Sighting("id", species, 40, -100, 1000L, birds, null, cell);
  }

  private void send(Sighting s, long gen) {
    raw.pipeInput(s.key(), RawEvent.of(s, gen));
  }

  private void sendAt(Sighting s, long gen, Instant at) {
    raw.pipeInput(s.key(), RawEvent.of(s, gen), at);
  }

  private void reset(long id, String... retain) {
    for (TestInputTopic<String, RawEvent> topic : List.of(raw, effortRaw, tracksRaw)) {
      topic.pipeInput("__reset__", RawEvent.of(new ResetMarker(id, "test", 12, List.of(retain))));
    }
  }

  private void checklist(String id, String cell, int minutes, long gen) {
    effortRaw.pipeInput(cell, RawEvent.of(new Checklist(id, "o", 40, -100, 0, minutes, cell), gen));
  }

  /** Replays an output like a compacted-topic reader: last value per key wins, null deletes. */
  private static Map<String, AggEvent> materialize(TestOutputTopic<String, AggEvent> topic) {
    Map<String, AggEvent> view = new LinkedHashMap<>();
    for (KeyValue<String, AggEvent> kv : topic.readKeyValuesToList()) {
      if (kv.value == null) {
        view.remove(kv.key);
      } else {
        view.put(kv.key, kv.value);
      }
    }
    view.keySet().removeIf(AggKey::isReset);
    return view;
  }

  @Test
  void countsSightingsAndBirdsPerCellAndSpecies() {
    send(sighting("84a", "Robin", 1), 0);
    send(sighting("84a", "Robin", 3), 0);
    send(sighting("84b", "Robin", 1), 0);
    send(sighting("84a", "Cardinal", 2), 0);

    Map<String, AggEvent> view = materialize(agg);

    assertThat(view).hasSize(3);
    assertThat(view.get(AggKey.of("84a", "Robin")).count().sightings()).isEqualTo(2);
    assertThat(view.get(AggKey.of("84a", "Robin")).count().birds()).isEqualTo(4);
    assertThat(view.get(AggKey.of("84a", "Cardinal")).count().birds()).isEqualTo(2);
  }

  @Test
  void resetClearsEverythingAndEmitsTombstonesAndANotice() {
    send(sighting("84a", "Robin", 1), 0);
    send(sighting("84b", "Jay", 1), 0);
    reset(111);

    List<KeyValue<String, AggEvent>> out = agg.readKeyValuesToList();
    AggEvent notice = out.get(out.size() - 1).value;
    assertThat(notice.resetId()).isEqualTo(111);
    assertThat(notice.clearedKeys()).isEqualTo(2);
    Map<String, AggEvent> view = new LinkedHashMap<>();
    out.forEach(kv -> {
      if (kv.value == null) {
        view.remove(kv.key);
      } else {
        view.put(kv.key, kv.value);
      }
    });
    view.keySet().removeIf(AggKey::isReset);
    assertThat(view).isEmpty();
  }

  @Test
  void dataFromBeforeAResetIsNeverCountedAfterIt() {
    send(sighting("84a", "Robin", 1), 0);
    reset(111);
    // Late arrivals from generation 0, e.g. a chunk committed just after the marker: dropped.
    send(sighting("84a", "Robin", 5), 0);
    send(sighting("84c", "Hawk", 1), 0);
    // New data ingested under the new generation: counted from zero.
    send(sighting("84a", "Robin", 2), 111);

    Map<String, AggEvent> counts = materialize(agg);

    assertThat(counts).containsOnlyKeys(AggKey.of("84a", "Robin"));
    assertThat(counts.get(AggKey.of("84a", "Robin")).count().sightings()).isEqualTo(1);
    assertThat(counts.get(AggKey.of("84a", "Robin")).count().birds()).isEqualTo(2);
  }

  @Test
  void secondResetAlsoInvalidatesTheFirstResetsGeneration() {
    reset(111);
    send(sighting("84a", "Robin", 1), 111);
    reset(222);
    send(sighting("84a", "Robin", 1), 111); // ingested under 111, arrives after 222: dropped
    send(sighting("84a", "Robin", 1), 222);

    assertThat(materialize(agg).get(AggKey.of("84a", "Robin")).count().sightings()).isEqualTo(1);
  }

  @Test
  void effortIsSummedPerCellWithTheSameResetRules() {
    effortRaw.pipeInput("84a", RawEvent.of(new Checklist("c1", "o", 40, -100, 0, 60, "84a"), 0));
    effortRaw.pipeInput("84a", RawEvent.of(new Checklist("c2", "o", 40, -100, 0, 30, "84a"), 0));
    reset(111);
    effortRaw.pipeInput("84a", RawEvent.of(new Checklist("c3", "o", 40, -100, 0, 45, "84a"), 0));
    effortRaw.pipeInput("84b", RawEvent.of(new Checklist("c4", "o", 40, -100, 0, 20, "84b"), 111));

    Map<String, AggEvent> view = materialize(effortAgg);

    assertThat(view).containsOnlyKeys("84b");
    assertThat(view.get("84b").effort().checklists()).isEqualTo(1);
    assertThat(view.get("84b").effort().minutes()).isEqualTo(20);
  }

  @Test
  void historyHoldsTenSecondBucketsPerGenerationAndResetMarkers() {
    sendAt(sighting("84a", "Robin", 2), 0, T0.plusSeconds(1));
    sendAt(sighting("84a", "Robin", 1), 0, T0.plusSeconds(4));
    sendAt(sighting("84a", "Robin", 1), 0, T0.plusSeconds(12)); // next bucket
    driver.advanceWallClockTime(Duration.ofSeconds(2));           // flush pending deltas
    raw.pipeInput("__reset__", RawEvent.of(new ResetMarker(111, "t", 12)), T0.plusSeconds(15));
    sendAt(sighting("84a", "Robin", 5), 111, T0.plusSeconds(16));
    driver.advanceWallClockTime(Duration.ofSeconds(2));

    // Sum deltas per key, as the view's history store does.
    Map<String, long[]> buckets = new HashMap<>();
    List<HistoryEvent> resets = new java.util.ArrayList<>();
    for (HistoryEvent e : history.readValuesToList()) {
      if (e.type() == HistoryEvent.Type.RESET) {
        resets.add(e);
        continue;
      }
      long[] v = buckets.computeIfAbsent(e.key(), k -> new long[2]);
      v[0] += e.sightings();
      v[1] += e.birds();
    }
    long b0 = T0.toEpochMilli();
    assertThat(buckets.get("0|" + b0 + "|84a|Robin")).containsExactly(2, 3);
    assertThat(buckets.get("0|" + (b0 + 10_000) + "|84a|Robin")).containsExactly(1, 1);
    assertThat(buckets.get("111|" + (b0 + 10_000) + "|84a|Robin")).containsExactly(1, 5);
    assertThat(resets).extracting(HistoryEvent::gen).containsExactly(111L);
    assertThat(resets.get(0).atMs()).isEqualTo(T0.plusSeconds(15).toEpochMilli());
  }

  // ------------------------------------------------------------------ retain

  @Test
  void retainKeepsChosenSpeciesAndClearsTheRest() {
    send(sighting("84a", "Robin", 2), 0);
    send(sighting("84b", "Robin", 1), 0);
    send(sighting("84a", "Jay", 4), 0);
    reset(111, "Robin");

    Map<String, AggEvent> view = materialize(agg);
    assertThat(view).containsOnlyKeys(AggKey.of("84a", "Robin"), AggKey.of("84b", "Robin"));
    var robin = view.get(AggKey.of("84a", "Robin")).count();
    assertThat(robin.sightings()).isEqualTo(1);
    assertThat(robin.birds()).isEqualTo(2);
    assertThat(robin.birdsSinceClear()).isZero(); // effort restarts, so per-hour restarts too
  }

  @Test
  void retainedSpeciesKeepsCountingAndTracksBirdsSinceTheClear() {
    send(sighting("84a", "Robin", 2), 0);
    reset(111, "Robin");
    send(sighting("84a", "Robin", 3), 111);

    var robin = materialize(agg).get(AggKey.of("84a", "Robin")).count();
    assertThat(robin.sightings()).isEqualTo(2);
    assertThat(robin.birds()).isEqualTo(5);
    assertThat(robin.sightingsSinceClear()).isEqualTo(1);
    assertThat(robin.birdsSinceClear()).isEqualTo(3);
    assertThat(robin.birdsForEffort()).isEqualTo(3);
  }

  @Test
  void inFlightDataOfARetainedSpeciesIsCountedOtherSpeciesIsDropped() {
    send(sighting("84a", "Robin", 1), 0);
    reset(111, "Robin");
    // Stamped before the Clear, arriving after it (a chunk committed just after the marker).
    send(sighting("84a", "Robin", 5), 0);
    send(sighting("84c", "Robin", 1), 0);
    send(sighting("84a", "Jay", 7), 0);

    Map<String, AggEvent> view = materialize(agg);
    assertThat(view).containsOnlyKeys(AggKey.of("84a", "Robin"), AggKey.of("84c", "Robin"));
    assertThat(view.get(AggKey.of("84a", "Robin")).count().birds()).isEqualTo(6);
    assertThat(view.get(AggKey.of("84c", "Robin")).count().birds()).isEqualTo(1);
  }

  @Test
  void effortIsAlwaysClearedEvenWhenSpeciesAreRetained() {
    checklist("c1", "84a", 60, 0);
    reset(111, "Robin");
    checklist("c2", "84a", 45, 0);   // in flight from before: dropped, effort is never retained
    checklist("c3", "84b", 20, 111);

    Map<String, AggEvent> view = materialize(effortAgg);
    assertThat(view).containsOnlyKeys("84b");
  }

  @Test
  void survivalNeedsEveryResetInBetweenToRetainTheSpecies() {
    send(sighting("84a", "Robin", 1), 0);
    reset(111, "Robin");
    reset(222); // full Clear
    send(sighting("84a", "Robin", 9), 0);    // two resets ago, a full Clear since: dropped
    send(sighting("84a", "Robin", 9), 111);  // one reset ago, a full Clear: dropped
    send(sighting("84d", "Robin", 1), 222);

    Map<String, AggEvent> view = materialize(agg);
    assertThat(view).containsOnlyKeys(AggKey.of("84d", "Robin"));
  }

  @Test
  void chainedRetainsCarryTheFullTotals() {
    send(sighting("84a", "Robin", 1), 0);
    reset(111, "Robin", "Jay");
    send(sighting("84a", "Robin", 2), 111);
    send(sighting("84a", "Jay", 3), 111);
    reset(222, "Robin");
    send(sighting("84a", "Robin", 4), 0); // stamped two Clears ago, Robin kept by both: counted

    Map<String, AggEvent> view = materialize(agg);
    assertThat(view).containsOnlyKeys(AggKey.of("84a", "Robin"));
    var robin = view.get(AggKey.of("84a", "Robin")).count();
    assertThat(robin.sightings()).isEqualTo(3);
    assertThat(robin.birds()).isEqualTo(7);
    assertThat(robin.birdsSinceClear()).isEqualTo(4);
  }

  @Test
  void aRepeatedMarkerIsIgnored() {
    send(sighting("84a", "Robin", 1), 0);
    reset(111, "Robin");
    send(sighting("84a", "Robin", 1), 111);
    reset(111, "Robin"); // the same marker again (e.g. re-delivered): must not reset since-clear
    assertThat(materialize(agg).get(AggKey.of("84a", "Robin")).count().birdsSinceClear())
        .isEqualTo(1);
  }

  @Test
  void historyGetsACarryRecordForEachRetainedKeyAfterTheResetMarker() {
    sendAt(sighting("84a", "Robin", 2), 0, T0.plusSeconds(1));
    sendAt(sighting("84a", "Jay", 1), 0, T0.plusSeconds(2));
    driver.advanceWallClockTime(Duration.ofSeconds(2));
    history.readValuesToList();
    raw.pipeInput("__reset__",
        RawEvent.of(new ResetMarker(111, "t", 12, List.of("Robin"))), T0.plusSeconds(15));

    List<HistoryEvent> out = history.readValuesToList();
    assertThat(out).extracting(HistoryEvent::type)
        .containsExactly(HistoryEvent.Type.RESET, HistoryEvent.Type.CARRY);
    HistoryEvent carry = out.get(1);
    assertThat(carry.gen()).isEqualTo(111);
    assertThat(carry.species()).isEqualTo("Robin");
    assertThat(carry.sightings()).isEqualTo(1);
    assertThat(carry.birds()).isEqualTo(2);
  }

  // ------------------------------------------------------------------ tracks

  private void fix(String tag, String species, double lat, long at, long gen) {
    tracksRaw.pipeInput(tag, RawEvent.of(new io.avian.common.model.Fix(tag, species, lat, -90, at),
        gen));
  }

  @Test
  void tracksKeepFixesInTimeOrderAndCountEveryFix() {
    fix("T1", "Mallard", 45, 1000, 0);
    fix("T1", "Mallard", 44, 3000, 0);
    fix("T1", "Mallard", 44.5, 2000, 0); // arrives late: inserted in time order
    var t = materialize(tracksAgg).get("T1").track();
    assertThat(t.fixes()).isEqualTo(3);
    assertThat(t.points()).extracting(p -> p[2]).containsExactly(1000.0, 2000.0, 3000.0);
  }

  @Test
  void tracksKeepOnlyTheNewestPoints() {
    for (int i = 0; i < io.avian.common.model.Track.MAX_POINTS + 30; i++) {
      fix("T1", "Mallard", 40, i, 0);
    }
    var t = materialize(tracksAgg).get("T1").track();
    assertThat(t.fixes()).isEqualTo(io.avian.common.model.Track.MAX_POINTS + 30);
    assertThat(t.points()).hasSize(io.avian.common.model.Track.MAX_POINTS);
    assertThat(t.points().get(0)[2]).isEqualTo(30.0);
  }

  @Test
  void clearDropsTracksExceptKeptSpeciesAndStragglersFollowTheSameRule() {
    fix("T1", "Mallard", 45, 1000, 0);
    fix("T2", "Bald Eagle", 45, 1000, 0);
    reset(111, "Mallard");
    fix("T1", "Mallard", 44, 2000, 0);    // in flight, kept species: counted
    fix("T2", "Bald Eagle", 44, 2000, 0); // in flight, not kept: dropped
    fix("T3", "Bald Eagle", 44, 2000, 111);

    Map<String, AggEvent> view = materialize(tracksAgg);
    assertThat(view).containsOnlyKeys("T1", "T3");
    assertThat(view.get("T1").track().fixes()).isEqualTo(2);
    assertThat(view.get("T3").track().fixes()).isEqualTo(1);
  }
}
