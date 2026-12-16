package io.avian.ingest.inbox;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/** The counters shown on the status page (GET /api/status). */
public final class IngestStats {

  final AtomicLong filesCompleted = new AtomicLong();
  final AtomicLong filesFailed = new AtomicLong();
  final AtomicLong accepted = new AtomicLong();
  final AtomicLong rejected = new AtomicLong();
  final AtomicLong transactions = new AtomicLong();
  /**
   * Rows from files sent before a Clear, thrown away because the Clear didn't retain their species.
   */
  final AtomicLong droppedByReset = new AtomicLong();
  final AtomicReference<FileReport> lastFile = new AtomicReference<>();
  final AtomicReference<String> lastError = new AtomicReference<>();

  @JsonProperty
  public long filesCompleted() {
    return filesCompleted.get();
  }

  @JsonProperty
  public long filesFailed() {
    return filesFailed.get();
  }

  @JsonProperty
  public long accepted() {
    return accepted.get();
  }

  @JsonProperty
  public long rejected() {
    return rejected.get();
  }

  @JsonProperty
  public long droppedByReset() {
    return droppedByReset.get();
  }

  /** Inbox file lines handled: sent on to Kafka, rejected, or dropped by a Clear. */
  @JsonProperty
  public long linesHandled() {
    return accepted.get() + rejected.get() + droppedByReset.get();
  }

  @JsonProperty
  public long transactions() {
    return transactions.get();
  }

  @JsonProperty
  public FileReport lastFile() {
    return lastFile.get();
  }

  @JsonProperty
  public String lastError() {
    return lastError.get();
  }
}
