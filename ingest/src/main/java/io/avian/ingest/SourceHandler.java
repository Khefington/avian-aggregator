package io.avian.ingest;

import io.avian.common.csv.CsvReader;
import java.util.List;
import org.apache.kafka.clients.producer.ProducerRecord;

/** Converts rows of one kind of file into Kafka records. One implementation per file format. */
public interface SourceHandler {

  /** Throws {@link IllegalArgumentException} if the file can't be processed at all. */
  void validateHeader(List<String> header);

  /**
   * Maps one row to a record, or to a rejection with a human-readable reason.
   *
   * @param resetGen the reset generation the file was claimed under; must be stamped on the record
   */
  Mapped map(CsvReader.Row row, String claimId, long resetGen);

  /**
   * True if each row belongs to one species, so a Clear that retains species can keep some rows of
   * a file and drop the rest. False (observer effort) means a Clear always drops the whole file.
   */
  default boolean perSpecies() {
    return false;
  }

  /** @param species the row's species, for retain decisions; null if rows have none */
  record Mapped(ProducerRecord<String, byte[]> record, String rejectReason, String species) {
    public static Mapped ok(ProducerRecord<String, byte[]> record) {
      return new Mapped(record, null, null);
    }

    public static Mapped ok(ProducerRecord<String, byte[]> record, String species) {
      return new Mapped(record, null, species);
    }

    public static Mapped reject(String reason) {
      return new Mapped(null, reason, null);
    }

    public boolean accepted() {
      return record != null;
    }
  }
}
