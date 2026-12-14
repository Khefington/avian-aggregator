package io.avian.ingest.inbox;

import io.avian.common.KafkaSettings;
import io.avian.common.Topics;
import io.avian.common.model.LedgerEntry;
import io.avian.common.serde.JsonSerde;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * This service's copy of the ledger (avian.ingest.ledger): how far each taken file has been sent.
 *
 * The ledger note is sent in the same transaction as the file's records, so "the ledger says line N
 * is done" and "records 1 to N are in Kafka" are always both true or both false. That is what makes
 * a crash in the middle of a file safe: after a restart, reading carries on from line N + 1.
 */
public final class IngestLedger {
  private static final Logger LOG = LoggerFactory.getLogger(IngestLedger.class);

  private final Map<String, LedgerEntry> entries = new ConcurrentHashMap<>();

  public Optional<LedgerEntry> get(String claimId) {
    return Optional.ofNullable(entries.get(claimId));
  }

  public void put(LedgerEntry entry) {
    entries.put(entry.claimId(), entry);
  }

  public int size() {
    return entries.size();
  }

  /**
   * Reads the ledger from the beginning to its latest committed entry. Must run after the producer
   * is set up, which cancels any transaction a previous run of this instance left half done;
   * otherwise reading could wait behind it.
   */
  public static IngestLedger load(KafkaSettings settings, Duration timeout) {
    IngestLedger ledger = new IngestLedger();
    Deserializer<LedgerEntry> deser = JsonSerde.of(LedgerEntry.class).deserializer();

    Properties props = settings.withOverrides(settings.baseProperties());
    props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
    props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
    props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
        ByteArrayDeserializer.class.getName());

    try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(props)) {
      List<TopicPartition> parts = consumer.partitionsFor(Topics.INGEST_LEDGER).stream()
          .map(p -> new TopicPartition(p.topic(), p.partition()))
          .toList();
      consumer.assign(parts);
      consumer.seekToBeginning(parts);
      // For a reader that only sees committed transactions, this is the end of the committed
      // entries.
      Map<TopicPartition, Long> end = consumer.endOffsets(parts);
      Instant deadline = Instant.now().plus(timeout);

      while (!caughtUp(consumer, end)) {
        if (Instant.now().isAfter(deadline)) {
          throw new IllegalStateException("Timed out loading ingest ledger");
        }
        for (ConsumerRecord<String, byte[]> r : consumer.poll(Duration.ofMillis(500))) {
          LedgerEntry e = deser.deserialize(r.topic(), r.value());
          if (e == null) {
            ledger.entries.remove(r.key());
          } else {
            ledger.entries.put(r.key(), e);
          }
        }
      }
    }
    LOG.info("Loaded ingest ledger: {} claimed file(s) known", ledger.size());
    return ledger;
  }

  private static boolean caughtUp(KafkaConsumer<?, ?> consumer, Map<TopicPartition, Long> end) {
    for (Map.Entry<TopicPartition, Long> e : end.entrySet()) {
      if (consumer.position(e.getKey()) < e.getValue()) {
        return false;
      }
    }
    return true;
  }
}
