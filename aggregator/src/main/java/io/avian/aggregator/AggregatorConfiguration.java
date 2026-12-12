package io.avian.aggregator;

import com.fasterxml.jackson.annotation.JsonProperty;
import io.avian.common.KafkaSettings;
import io.dropwizard.core.Configuration;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import java.util.HashMap;
import java.util.Map;

public class AggregatorConfiguration extends Configuration {

  @Valid @NotNull private KafkaSettings kafka = new KafkaSettings();

  /** Shared by all replicas: this is what makes them one consumer group that splits partitions. */
  @NotEmpty private String applicationId = "avian-aggregator";

  @NotEmpty private String stateDir = "/tmp/kafka-streams";

  /** Warm copies of other tasks' state, so a failover doesn't wait for a full changelog restore. */
  @Min(0) private int standbyReplicas = 1;

  @Min(1) private int streamThreads = 1;

  /** EOS commit interval. Lower is fresher; higher means fewer transactions and more throughput. */
  @Min(10) private long commitIntervalMs = 500;

  private Map<String, String> streamsOverrides = new HashMap<>();

  @JsonProperty
  public KafkaSettings getKafka() {
    return kafka;
  }

  @JsonProperty
  public void setKafka(KafkaSettings kafka) {
    this.kafka = kafka;
  }

  @JsonProperty
  public String getApplicationId() {
    return applicationId;
  }

  @JsonProperty
  public void setApplicationId(String applicationId) {
    this.applicationId = applicationId;
  }

  @JsonProperty
  public String getStateDir() {
    return stateDir;
  }

  @JsonProperty
  public void setStateDir(String stateDir) {
    this.stateDir = stateDir;
  }

  @JsonProperty
  public int getStandbyReplicas() {
    return standbyReplicas;
  }

  @JsonProperty
  public void setStandbyReplicas(int standbyReplicas) {
    this.standbyReplicas = standbyReplicas;
  }

  @JsonProperty
  public int getStreamThreads() {
    return streamThreads;
  }

  @JsonProperty
  public void setStreamThreads(int streamThreads) {
    this.streamThreads = streamThreads;
  }

  @JsonProperty
  public long getCommitIntervalMs() {
    return commitIntervalMs;
  }

  @JsonProperty
  public void setCommitIntervalMs(long commitIntervalMs) {
    this.commitIntervalMs = commitIntervalMs;
  }

  @JsonProperty
  public Map<String, String> getStreamsOverrides() {
    return streamsOverrides;
  }

  @JsonProperty
  public void setStreamsOverrides(Map<String, String> streamsOverrides) {
    this.streamsOverrides = streamsOverrides == null ? new HashMap<>() : streamsOverrides;
  }
}
