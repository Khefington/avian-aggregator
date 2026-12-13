package io.avian.view;

import com.fasterxml.jackson.annotation.JsonProperty;
import io.avian.common.KafkaSettings;
import io.dropwizard.core.Configuration;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;

public class ViewConfiguration extends Configuration {

  @Valid @NotNull private KafkaSettings kafka = new KafkaSettings();

  /** Stable per-replica id; part of the reset producer's transactional.id. */
  @NotEmpty private String instanceId = "1";

  /** How often browsers receive batched changes. Batching keeps 500+ updates/s off the UI thread. */
  @Min(50) private long broadcastIntervalMs = 500;

  @Min(1) private long heartbeatSeconds = 15;

  /** Above this many changed keys in one interval, send a full snapshot instead of a diff. */
  @Min(1) private int maxDiffSize = 4000;

  /** How far back the history scrubber goes. The history topic keeps one hour more. */
  @Min(1) private int historyRetentionHours = 24;

  /** Where the embedded history database lives (rebuilt from Kafka at startup). */
  @NotEmpty private String historyDir = "/tmp";

  @NotEmpty private String historyMemoryLimit = "256MB";

  /** The ingest service, which runs scenarios. The UI talks to it through this view. */
  @NotEmpty private String ingestUrl = "http://ingest:8080";

  /** The aggregator's Kafka Streams application.id: its consumer lag is the "backlog" figure. */
  @NotEmpty private String aggregatorGroupId = "avian-aggregator";

  @JsonProperty
  public String getAggregatorGroupId() {
    return aggregatorGroupId;
  }

  @JsonProperty
  public void setAggregatorGroupId(String aggregatorGroupId) {
    this.aggregatorGroupId = aggregatorGroupId;
  }

  @JsonProperty
  public int getHistoryRetentionHours() {
    return historyRetentionHours;
  }

  @JsonProperty
  public void setHistoryRetentionHours(int historyRetentionHours) {
    this.historyRetentionHours = historyRetentionHours;
  }

  @JsonProperty
  public String getHistoryDir() {
    return historyDir;
  }

  @JsonProperty
  public void setHistoryDir(String historyDir) {
    this.historyDir = historyDir;
  }

  @JsonProperty
  public String getHistoryMemoryLimit() {
    return historyMemoryLimit;
  }

  @JsonProperty
  public void setHistoryMemoryLimit(String historyMemoryLimit) {
    this.historyMemoryLimit = historyMemoryLimit;
  }

  @JsonProperty
  public String getIngestUrl() {
    return ingestUrl;
  }

  @JsonProperty
  public void setIngestUrl(String ingestUrl) {
    this.ingestUrl = ingestUrl;
  }

  @JsonProperty
  public KafkaSettings getKafka() {
    return kafka;
  }

  @JsonProperty
  public void setKafka(KafkaSettings kafka) {
    this.kafka = kafka;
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
  public long getBroadcastIntervalMs() {
    return broadcastIntervalMs;
  }

  @JsonProperty
  public void setBroadcastIntervalMs(long broadcastIntervalMs) {
    this.broadcastIntervalMs = broadcastIntervalMs;
  }

  @JsonProperty
  public long getHeartbeatSeconds() {
    return heartbeatSeconds;
  }

  @JsonProperty
  public void setHeartbeatSeconds(long heartbeatSeconds) {
    this.heartbeatSeconds = heartbeatSeconds;
  }

  @JsonProperty
  public int getMaxDiffSize() {
    return maxDiffSize;
  }

  @JsonProperty
  public void setMaxDiffSize(int maxDiffSize) {
    this.maxDiffSize = maxDiffSize;
  }
}
