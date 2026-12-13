package io.avian.ingest;

import com.fasterxml.jackson.annotation.JsonProperty;
import io.avian.common.KafkaSettings;
import io.avian.ingest.inbox.SourceConfig;
import io.dropwizard.core.Configuration;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import java.util.List;

public class IngestConfiguration extends Configuration {

  @Valid @NotNull private KafkaSettings kafka = new KafkaSettings();

  /** The single root directory every source file is derived from. */
  @NotEmpty private String inboxRoot = "/data/inbox";

  /** One entry per subdirectory of {@link #inboxRoot}. Add an entry to watch another one. */
  @Valid @NotEmpty private List<SourceConfig> sources = List.of(new SourceConfig());

  /**
   * Stable per-replica id. It becomes part of the Kafka transactional.id, which is what lets Kafka
   * fence a zombie copy of this replica. In Swarm, set it from {@code {{.Task.Slot}}}.
   */
  @NotEmpty private String instanceId = "1";

  @Min(0) @Max(15) private int h3Resolution = 4;

  @Min(100) private long pollIntervalMs = 1000;

  /** Lines per Kafka transaction. Each chunk commits sightings and ledger progress atomically. */
  @Min(1) private int chunkSize = 5000;

  @Min(10_000) private int transactionTimeoutMs = 120_000;

  @JsonProperty
  public KafkaSettings getKafka() {
    return kafka;
  }

  @JsonProperty
  public void setKafka(KafkaSettings kafka) {
    this.kafka = kafka;
  }

  @JsonProperty
  public String getInboxRoot() {
    return inboxRoot;
  }

  @JsonProperty
  public void setInboxRoot(String inboxRoot) {
    this.inboxRoot = inboxRoot;
  }

  @JsonProperty
  public List<SourceConfig> getSources() {
    return sources;
  }

  @JsonProperty
  public void setSources(List<SourceConfig> sources) {
    this.sources = sources;
  }

  @JsonProperty
  public String getInstanceId() {
    return instanceId;
  }

  @JsonProperty
  public void setInstanceId(String instanceId) {
    this.instanceId = instanceId;
  }

  @JsonProperty
  public int getH3Resolution() {
    return h3Resolution;
  }

  @JsonProperty
  public void setH3Resolution(int h3Resolution) {
    this.h3Resolution = h3Resolution;
  }

  @JsonProperty
  public long getPollIntervalMs() {
    return pollIntervalMs;
  }

  @JsonProperty
  public void setPollIntervalMs(long pollIntervalMs) {
    this.pollIntervalMs = pollIntervalMs;
  }

  @JsonProperty
  public int getChunkSize() {
    return chunkSize;
  }

  @JsonProperty
  public void setChunkSize(int chunkSize) {
    this.chunkSize = chunkSize;
  }

  @JsonProperty
  public int getTransactionTimeoutMs() {
    return transactionTimeoutMs;
  }

  @JsonProperty
  public void setTransactionTimeoutMs(int transactionTimeoutMs) {
    this.transactionTimeoutMs = transactionTimeoutMs;
  }
}
