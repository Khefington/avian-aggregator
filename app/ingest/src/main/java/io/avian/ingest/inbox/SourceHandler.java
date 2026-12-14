package io.avian.ingest.inbox;

import io.avian.common.csv.CsvRow;
import java.util.List;

/** Turns the rows of one kind of file into Kafka records. There is one of these per file format. */
public interface SourceHandler {

  /** Raises IllegalArgumentException if the file can't be used at all. */
  void validateHeader(List<String> header);

  /**
   * Turns one row into a record, or a rejection with a readable reason.
   *
   * @param resetGen the generation the file was taken in; it must be stamped on the record
   */
  MappedRow map(CsvRow row, String claimId, long resetGen);

  /**
   * True if each row is about one species, so a Clear that retains species can retain some rows of
   * a file and drop the rest. False (effort) means a Clear always drops the whole file.
   */
  default boolean perSpecies() {
    return false;
  }

}
