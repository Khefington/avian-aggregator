package io.avian.ingest.inbox;

import io.avian.common.csv.CsvRow;
import java.util.List;

/** Converts rows of one kind of file into Kafka records. One implementation per file format. */
public interface SourceHandler {

  /** Throws {@link IllegalArgumentException} if the file can't be processed at all. */
  void validateHeader(List<String> header);

  /**
   * Maps one row to a record, or to a rejection with a human-readable reason.
   *
   * @param resetGen the reset generation the file was claimed under; must be stamped on the record
   */
  MappedRow map(CsvRow row, String claimId, long resetGen);

  /**
   * True if each row belongs to one species, so a Clear that retains species can keep some rows of
   * a file and drop the rest. False (observer effort) means a Clear always drops the whole file.
   */
  default boolean perSpecies() {
    return false;
  }

}
