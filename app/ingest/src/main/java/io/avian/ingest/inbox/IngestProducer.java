package io.avian.ingest.inbox;

import io.avian.common.KafkaSettings;
import io.avian.common.Topics;
import io.avian.common.model.LedgerEntry;
import io.avian.common.serde.JsonSerde;
import io.avian.ingest.IngestConfiguration;
import java.time.Duration;
import java.util.Properties;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Sends this service's records to Kafka in transactions. Its transaction name is fixed per
 * instance, so a restarted instance fences (shuts out) its previous run and cancels whatever that
 * left half done.
 */
final class IngestProducer {
  private static final Logger LOG = LoggerFactory.getLogger(FileIngester.class);

  private final KafkaProducer<String, byte[]> producer;
  private final Serializer<LedgerEntry> ledgerSer = JsonSerde.of(LedgerEntry.class).serializer();

  IngestProducer(IngestConfiguration cfg) {
    producer = new KafkaProducer<>(props(cfg));
    // Cancel anything a previous run with the same transaction name left half done, and fence that
    // run.
    producer.initTransactions();
  }

  void beginTransaction() {
    producer.beginTransaction();
  }

  void send(ProducerRecord<String, byte[]> record) {
    producer.send(record);
  }

  /** Adds the ledger note to the open transaction, so it is saved together with the records. */
  void sendLedger(LedgerEntry entry) {
    producer.send(new ProducerRecord<>(Topics.INGEST_LEDGER, entry.claimId(),
        ledgerSer.serialize(Topics.INGEST_LEDGER, entry)));
  }

  void commitTransaction() {
    producer.commitTransaction();
  }

  void abortQuietly() {
    try {
      producer.abortTransaction();
    } catch (KafkaException e) {
      LOG.warn("Abort failed (will be fenced/aborted on restart)", e);
    }
  }

  void close() {
    producer.close(Duration.ofSeconds(10));
  }

  private static Properties props(IngestConfiguration cfg) {
    KafkaSettings kafka = cfg.getKafka();
    Properties p = kafka.baseProperties();
    p.put(ProducerConfig.CLIENT_ID_CONFIG, "avian-ingest-" + cfg.getInstanceId());
    p.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "avian-ingest-" + cfg.getInstanceId());
    p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
    p.put(ProducerConfig.ACKS_CONFIG, "all");
    p.put(ProducerConfig.LINGER_MS_CONFIG, "10");
    p.put(ProducerConfig.BATCH_SIZE_CONFIG, String.valueOf(128 * 1024));
    p.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
    p.put(ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, String.valueOf(cfg.getTransactionTimeoutMs()));
    p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
    return kafka.withOverrides(p);
  }
}
