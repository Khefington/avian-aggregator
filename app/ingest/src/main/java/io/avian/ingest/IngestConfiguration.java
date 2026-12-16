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

/** The ingest service's settings, read from its YAML config file (and environment variables). */
public class IngestConfiguration extends Configuration {

  @Valid @NotNull private KafkaSettings kafka = new KafkaSettings();

  /** The inbox folder; every watched subfolder is inside it. */
  @NotEmpty private String inboxRoot = "/data/inbox";

  /** One entry per watched subfolder of the inbox. Add an entry to watch another one. */
  @Valid @NotEmpty private List<SourceConfig> sources = List.of(new SourceConfig());

  /**
   * A fixed id for each instance of the service. It becomes part of the instance's Kafka
   * transaction name, which lets Kafka shut out an old, stuck copy that comes back to life. Under
   * Swarm, set it from {{.Task.Slot}}.
   */
  @NotEmpty private String instanceId = "1";

  @Min(0) @Max(15) private int h3Resolution = 4;

  /** The aggregators' consumer group (their Kafka Streams application id), to read their backlog. */
  @NotEmpty private String aggregatorGroupId = "avian-aggregator";

  @Min(100) private long pollIntervalMs = 1000;

  /**
   * Lines per transaction. Each batch of lines is sent together with a ledger note saying how far
   * the file got.
   */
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
  public String getAggregatorGroupId() {
    return aggregatorGroupId;
  }

  @JsonProperty
  public void setAggregatorGroupId(String aggregatorGroupId) {
    this.aggregatorGroupId = aggregatorGroupId;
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
