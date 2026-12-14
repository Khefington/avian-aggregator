package io.avian.common;

import io.avian.common.model.RawEvent;
import io.avian.common.model.ResetMarker;
import io.avian.common.serde.JsonSerde;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Carries out a Clear: writes a Clear marker into every partition of every raw topic (sightings,
 * effort, tracks, zones), plus a record on avian.control, all in one transaction. Either every
 * partition gets the marker or none does, so a Clear can never be half done.
 *
 * Used by the view (the Clear button) and the scenario player (automatic Clear). Each user of this
 * class has its own fixed transaction name, so if it restarts, its unfinished transaction from
 * before the restart is cancelled rather than finished twice.
 */
public final class ResetPublisher implements AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(ResetPublisher.class);

  private final Serializer<RawEvent> rawSer = JsonSerde.of(RawEvent.class).serializer();
  private final Serializer<ResetMarker> markerSer = JsonSerde.of(ResetMarker.class).serializer();
  private final KafkaProducer<String, byte[]> producer;
  private final String requestedBy;
  private long lastResetId;

  /**
   * @param name a name unique to each instance of the caller, for example view-1 or scenario-2
   */
  public ResetPublisher(KafkaSettings kafka, String name) {
    this.requestedBy = name;
    Properties p = kafka.baseProperties();
    p.put(ProducerConfig.CLIENT_ID_CONFIG, "avian-reset-" + name);
    p.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "avian-reset-" + name);
    p.put(ProducerConfig.ACKS_CONFIG, "all");
    p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
    p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
    producer = new KafkaProducer<>(kafka.withOverrides(p));
    producer.initTransactions();
  }

  /** Clears everything except the listed species (an empty list clears everything). */
  public synchronized ResetMarker reset(List<String> retainSpecies) {
    // The id is a timestamp only so it is easy to read; what matters is that it is unique.
    long id = Math.max(System.currentTimeMillis(), lastResetId + 1);
    List<PartitionInfo> partitions = producer.partitionsFor(Topics.RAW);
    ResetMarker marker = new ResetMarker(id, requestedBy, partitions.size(), retainSpecies);
    byte[] raw = rawSer.serialize(Topics.RAW, RawEvent.of(marker));

    producer.beginTransaction();
    try {
      int sent = 0;
      for (String topic : Topics.RESETTABLE_INPUTS) {
        for (PartitionInfo pi : producer.partitionsFor(topic)) {
          producer.send(new ProducerRecord<>(topic, pi.partition(), "__reset__", raw));
          sent++;
        }
      }
      producer.send(new ProducerRecord<>(Topics.CONTROL, Topics.controlResetKey(id),
          markerSer.serialize(Topics.CONTROL, marker)));
      producer.commitTransaction();
      LOG.info("Published reset {} to {} partitions, retaining {}", id, sent,
          marker.retainSpecies().isEmpty() ? "nothing" : marker.retainSpecies());
    } catch (KafkaException e) {
      try {
        producer.abortTransaction();
      } catch (KafkaException abortFailure) {
        e.addSuppressed(abortFailure);
      }
      throw e;
    }
    lastResetId = id;
    return marker;
  }

  @Override
  public void close() {
    producer.close(Duration.ofSeconds(10));
  }
}
