package io.avian.aggregator;

import io.avian.common.Topics;
import io.avian.common.model.AggEvent;
import io.avian.common.model.AggKey;
import io.avian.common.model.Checklist;
import io.avian.common.model.Fix;
import io.avian.common.model.HistoryEvent;
import io.avian.common.model.RawEvent;
import io.avian.common.model.ResetChain;
import io.avian.common.model.ResetMarker;
import io.avian.common.model.RoutePlan;
import io.avian.common.model.Sighting;
import io.avian.common.model.Zone;
import io.avian.common.serde.JsonSerde;
import java.nio.file.Files;
import java.time.Duration;
import java.time.Instant;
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

/**
 * Runs the aggregator's counting in Kafka's test driver, without a real Kafka: records go into the
 * raw topics, and totals and history come out. Helpers send records and Clears the same way the
 * ingest service does.
 */
abstract class TopologyTestBase {

  static final Instant T0 = Instant.parse("2026-11-04T12:00:00Z");

  protected TopologyTestDriver driver;
  protected TestInputTopic<String, RawEvent> raw;
  protected TestInputTopic<String, RawEvent> effortRaw;
  protected TestOutputTopic<String, AggEvent> agg;
  protected TestOutputTopic<String, AggEvent> effortAgg;
  protected TestOutputTopic<String, HistoryEvent> history;
  protected TestInputTopic<String, RawEvent> tracksRaw;
  protected TestOutputTopic<String, AggEvent> tracksAgg;
  protected TestInputTopic<String, RawEvent> zonesRaw;
  protected TestOutputTopic<String, AggEvent> zonesAgg;
  // The clears the aggregator's ControlFollower has seen; commit() adds to it.
  protected ResetChain committed = ResetChain.empty();

  @BeforeEach
  void setUp() throws Exception {
    Properties p = new Properties();
    p.put(StreamsConfig.APPLICATION_ID_CONFIG, "test");
    p.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
    p.put(StreamsConfig.STATE_DIR_CONFIG, Files.createTempDirectory("streams").toString());
    // Same RocksDB memory settings as in production, so a broken setting fails here first.
    p.put(StreamsConfig.ROCKSDB_CONFIG_SETTER_CLASS_CONFIG, BoundedRocksDb.class.getName());
    driver = new TopologyTestDriver(AggregatorTopology.build(() -> committed), p, T0);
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
    zonesRaw = driver.createInputTopic(Topics.ZONES_RAW, Serdes.String().serializer(), rawSer, T0,
        Duration.ofMillis(1));
    zonesAgg = driver.createOutputTopic(Topics.ZONES_AGG, Serdes.String().deserializer(),
        aggDeser);
  }

  @AfterEach
  void tearDown() {
    driver.close();
  }

  protected static Sighting sighting(String cell, String species, int birds) {
    return new Sighting("id", species, 40, -100, 1000L, birds, null, cell);
  }

  protected void send(Sighting s, long gen) {
    raw.pipeInput(s.key(), RawEvent.of(s, gen));
  }

  protected void sendAt(Sighting s, long gen, Instant at) {
    raw.pipeInput(s.key(), RawEvent.of(s, gen), at);
  }

  protected void reset(long id, String... retain) {
    for (TestInputTopic<String, RawEvent> topic : List.of(raw, effortRaw, tracksRaw, zonesRaw)) {
      topic.pipeInput("__reset__", RawEvent.of(new ResetMarker(id, "test", 12, List.of(retain))));
    }
  }

  /**
   * A clear that is committed (the ControlFollower has seen it on avian.control) but whose markers
   * haven't reached the partitions yet; reset(id) sends them.
   */
  protected void commit(long id, String... retain) {
    committed = committed.append(new ResetMarker(id, "test", 12, List.of(retain)));
  }

  protected void checklist(String id, String cell, int minutes, long gen) {
    effortRaw.pipeInput(cell, RawEvent.of(new Checklist(id, "o", 40, -100, 0, minutes, cell), gen));
  }

  /**
   * Reads an output topic the way a view does: the latest value per key wins, and an empty value
   * removes the key.
   */
  protected static Map<String, AggEvent> materialize(TestOutputTopic<String, AggEvent> topic) {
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

  protected void fix(String tag, String species, double lat, long at, long gen) {
    tracksRaw.pipeInput(tag, RawEvent.of(new Fix(tag, species, lat, -90, at),
        gen));
  }

  /** A route from 30°N to 50°N along longitude 90°W, flown between start and end (ms). */
  protected void route(String tag, String species, long start, long end, long gen) {
    RoutePlan plan = new RoutePlan(tag, species, start, end,
        List.of(new double[] {-90, 30}, new double[] {-90, 50}));
    tracksRaw.pipeInput(tag, RawEvent.of(plan, gen));
  }

  protected void zone(String id, long gen) {
    Zone z = Zone.circle(id, Zone.HPAI, "Control zone " + id, -90, 35, 50, 1000);
    zonesRaw.pipeInput(id, RawEvent.of(z, gen));
  }
}
