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

/** The aggregator's settings, read from its YAML config file (and environment variables). */
public class AggregatorConfiguration extends Configuration {

  @Valid @NotNull private KafkaSettings kafka = new KafkaSettings();

  /**
   * The name every aggregator instance shares. Instances with the same application id form one
   * consumer group (a team) and split the partitions between them.
   */
  @NotEmpty private String applicationId = "avian-aggregator";

  @NotEmpty private String stateDir = "/tmp/kafka-streams";

  /**
   * How many standby replicas (warm spare copies of each partition's state store) to keep on other
   * aggregators, so if one stops, another can take over without rebuilding its totals from scratch.
   */
  @Min(0) private int standbyReplicas = 1;

  @Min(1) private int streamThreads = 1;

  /**
   * How often (ms) the aggregator commits its work. Lower shows changes sooner; higher does fewer
   * commits and handles more records per second.
   */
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
