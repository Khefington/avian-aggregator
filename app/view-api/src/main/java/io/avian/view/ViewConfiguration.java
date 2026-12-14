package io.avian.view;

import com.fasterxml.jackson.annotation.JsonProperty;
import io.avian.common.KafkaSettings;
import io.dropwizard.core.Configuration;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;

/** The view service's settings, read from its YAML config file (and environment variables). */
public class ViewConfiguration extends Configuration {

  @Valid @NotNull private KafkaSettings kafka = new KafkaSettings();

  /** A fixed id for each instance of the view; part of its Clear sender's transaction name. */
  @NotEmpty private String instanceId = "1";

  /**
   * How often (ms) browsers receive the collected changes. Collecting them keeps hundreds of
   * updates a second from overwhelming the page.
   */
  @Min(50) private long broadcastIntervalMs = 500;

  @Min(1) private long heartbeatSeconds = 15;

  /**
   * If more keys than this changed in one interval, send the whole map instead of just the changes.
   */
  @Min(1) private int maxDiffSize = 4000;

  /** How far back (hours) the history slider goes. The history topic keeps one hour more. */
  @Min(1) private int historyRetentionHours = 24;

  /** Where the history database is kept. It is rebuilt from Kafka at every start. */
  @NotEmpty private String historyDir = "/tmp";

  @NotEmpty private String historyMemoryLimit = "256MB";

  /**
   * The address of the ingest service, which runs scenarios. The browser reaches it through this
   * view.
   */
  @NotEmpty private String ingestUrl = "http://ingest:8080";

  /** The aggregator's name in Kafka. How far it is behind is shown as the "backlog". */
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
