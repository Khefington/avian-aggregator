package io.avian.ingest.inbox;

import org.apache.kafka.clients.producer.ProducerRecord;

/**
 * One row turned into a Kafka record, or the reason it was rejected.
 *
 * @param species the row's species, so a Clear can decide whether to retain it; null if rows have
 *   none
 */
record MappedRow(ProducerRecord<String, byte[]> record, String rejectReason, String species) {
  public static MappedRow ok(ProducerRecord<String, byte[]> record) {
    return new MappedRow(record, null, null);
  }

  public static MappedRow ok(ProducerRecord<String, byte[]> record, String species) {
    return new MappedRow(record, null, species);
  }

  public static MappedRow reject(String reason) {
    return new MappedRow(null, reason, null);
  }

  public boolean accepted() {
    return record != null;
  }
}
