package io.avian.ingest;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/** Counters shown on {@code GET /api/status}. */
public final class IngestStats {

  public record FileReport(String source, String file, String claimId, long accepted,
      long rejected, long durationMs, long completedAtMs) {}

  final AtomicLong filesCompleted = new AtomicLong();
  final AtomicLong filesFailed = new AtomicLong();
  final AtomicLong accepted = new AtomicLong();
  final AtomicLong rejected = new AtomicLong();
  final AtomicLong transactions = new AtomicLong();
  /** Rows of pre-Clear files dropped because the Clear didn't retain their species. */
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
