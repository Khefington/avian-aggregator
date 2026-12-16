package io.avian.ingest.scenario;

import io.avian.common.KafkaSettings;
import io.avian.common.Topics;
import io.avian.common.geo.H3Cells;
import io.avian.common.model.Checklist;
import io.avian.common.model.Fix;
import io.avian.common.model.RawEvent;
import io.avian.common.model.ResetMarker;
import io.avian.common.model.RoutePlan;
import io.avian.common.model.Sighting;
import io.avian.common.model.Zone;
import io.avian.common.serde.JsonSerde;
import io.avian.common.sim.ChecklistRow;
import io.avian.common.sim.FixRow;
import io.avian.common.sim.SightingRow;
import io.avian.ingest.IngestConfiguration;
import java.time.Duration;
import java.util.Properties;
import java.util.function.Supplier;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringSerializer;

/**
 * Sends batches straight into the raw topics, one transaction per batch, stamped with a generation:
 * everything in KAFKA mode, and only the routes and zones in FILES mode. The Kafka connection is
 * made on first use and replaced after a failed transaction.
 */
final class ScenarioKafkaSender {
  private final IngestConfiguration cfg;
  private final H3Cells cells;
  private final SentMessages sent;
  private final Serializer<RawEvent> ser = JsonSerde.of(RawEvent.class).serializer();
  private KafkaProducer<String, byte[]> producer;

  ScenarioKafkaSender(IngestConfiguration cfg, H3Cells cells, SentMessages sent) {
    this.cfg = cfg;
    this.cells = cells;
    this.sent = sent;
  }

  void ensureStarted() {
    if (producer == null) {
      producer = new KafkaProducer<>(props(cfg.getKafka()));
      producer.initTransactions();
    }
  }

  /** Sends the batch in one transaction, stamped with the generation gen. */
  void send(ScenarioBatch b, long gen) {
    producer.beginTransaction();
    try {
      sendRecords(b, gen);
      producer.commitTransaction();
      sent.toKafka(b.messages());
    } catch (KafkaException e) {
      abortAndDrop();
      throw e;
    }
  }

  /**
   * Sends the batch inside a transaction, sends the Clear, then commits: the records sit before the
   * Clear marker in every partition but only become visible after it.
   */
  ResetMarker sendAcrossReset(ScenarioBatch b, long gen, Supplier<ResetMarker> reset) {
    producer.beginTransaction();
    try {
      sendRecords(b, gen);
      producer.flush();
      ResetMarker marker = reset.get();
      producer.commitTransaction();
      sent.toKafka(b.messages());
      return marker;
    } catch (KafkaException e) {
      abortAndDrop();
      throw e;
    }
  }

  void close() {
    if (producer != null) {
      producer.close(Duration.ofSeconds(10));
    }
  }

  /** Only the batch's routes and zones, in one transaction (FILES mode sends the rest as files). */
  void sendRoutesAndZones(ScenarioBatch b, long gen) {
    send(ScenarioBatch.of(b.routes(), b.zones()), gen);
  }

  private void sendRecords(ScenarioBatch b, long gen) {
    for (RoutePlan r : b.routes()) {
      producer.send(new ProducerRecord<>(Topics.TRACKS_RAW, r.tagId(),
          ser.serialize(Topics.TRACKS_RAW, RawEvent.of(r, gen))));
    }
    for (Zone z : b.zones()) {
      producer.send(new ProducerRecord<>(Topics.ZONES_RAW, z.zoneId(),
          ser.serialize(Topics.ZONES_RAW, RawEvent.of(z, gen))));
    }
    for (FixRow f : b.fixes()) {
      Fix fix = new Fix(f.tagId(), f.normalizedSpecies(), Double.parseDouble(f.lat()),
          Double.parseDouble(f.lon()), f.fixedAtMs());
      producer.send(new ProducerRecord<>(Topics.TRACKS_RAW, fix.tagId(),
          ser.serialize(Topics.TRACKS_RAW, RawEvent.of(fix, gen))));
    }
    for (ChecklistRow c : b.checklists()) {
      double lat = Double.parseDouble(c.lat());
      double lon = Double.parseDouble(c.lon());
      Checklist cl = new Checklist(c.checklistId(), c.observerId(), lat, lon, c.startedAtMs(),
          c.durationMinutes(), cells.cellOf(lat, lon));
      producer.send(new ProducerRecord<>(Topics.EFFORT_RAW, cl.key(),
          ser.serialize(Topics.EFFORT_RAW, RawEvent.of(cl, gen))));
    }
    for (SightingRow r : b.sightings()) {
      double lat = Double.parseDouble(r.lat());
      double lon = Double.parseDouble(r.lon());
      Sighting s = new Sighting(r.sightingId(), r.normalizedSpecies(), lat, lon,
          r.observedAtMs(), r.count(), r.observerId(), cells.cellOf(lat, lon));
      producer.send(new ProducerRecord<>(Topics.RAW, s.key(),
          ser.serialize(Topics.RAW, RawEvent.of(s, gen))));
    }
  }

  private void abortAndDrop() {
    try {
      producer.abortTransaction();
    } catch (KafkaException ignored) {
      // fenced (shut out by a newer instance) or broken: the next start makes a new connection
    }
    producer.close(Duration.ZERO);
    producer = null;
  }

  private Properties props(KafkaSettings kafka) {
    Properties p = kafka.baseProperties();
    p.put(ProducerConfig.CLIENT_ID_CONFIG, "avian-scenario-" + cfg.getInstanceId());
    p.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "avian-scenario-" + cfg.getInstanceId());
    p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
    p.put(ProducerConfig.ACKS_CONFIG, "all");
    p.put(ProducerConfig.LINGER_MS_CONFIG, "10");
    p.put(ProducerConfig.BATCH_SIZE_CONFIG, String.valueOf(128 * 1024));
    p.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
    p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
    return kafka.withOverrides(p);
  }
}
