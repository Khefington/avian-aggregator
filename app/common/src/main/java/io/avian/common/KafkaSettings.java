package io.avian.common;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotEmpty;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

/**
 * How to reach Kafka and how its topics are laid out. Every service reads these from its YAML
 * config file.
 */
public class KafkaSettings {

  @NotEmpty private String bootstrapServers = "localhost:9092";

  /**
   * Partitions per raw and aggregate topic. No more aggregator instances than this can share the
   * work.
   */
  @Min(1) private int partitions = 12;

  @Min(1) private short replicationFactor = 3;

  @Min(1) private int minInsyncReplicas = 2;

  /** How long (s) a service waits for Kafka at startup before giving up; Swarm then restarts it. */
  private long startupTimeoutSeconds = 300;

  /** Extra Kafka client settings, applied last, so they can be tuned without rebuilding. */
  private Map<String, String> clientOverrides = new HashMap<>();

  /** How long (hours) Kafka keeps the raw records: sightings, effort, GPS fixes. */
  @Min(1) private long rawRetentionHours = 168;

  /**
   * Optional network speed limits, in bytes per second per program, enforced by each broker. A
   * program talking to 3 brokers can therefore move up to 3 times this. 0 means no limit.
   */
  @Min(0) private long quotaProducerBytesPerSec;

  @Min(0) private long quotaConsumerBytesPerSec;

  /**
   * Address of the Schema Registry, which stores each topic's record format. Empty means don't
   * register.
   */
  private String schemaRegistryUrl = "";

  @JsonProperty
  public long getRawRetentionHours() {
    return rawRetentionHours;
  }

  @JsonProperty
  public void setRawRetentionHours(long v) {
    this.rawRetentionHours = v;
  }

  @JsonProperty
  public long getQuotaProducerBytesPerSec() {
    return quotaProducerBytesPerSec;
  }

  @JsonProperty
  public void setQuotaProducerBytesPerSec(long v) {
    this.quotaProducerBytesPerSec = v;
  }

  @JsonProperty
  public long getQuotaConsumerBytesPerSec() {
    return quotaConsumerBytesPerSec;
  }

  @JsonProperty
  public void setQuotaConsumerBytesPerSec(long v) {
    this.quotaConsumerBytesPerSec = v;
  }

  @JsonProperty
  public String getSchemaRegistryUrl() {
    return schemaRegistryUrl;
  }

  @JsonProperty
  public void setSchemaRegistryUrl(String v) {
    this.schemaRegistryUrl = v == null ? "" : v.trim();
  }

  @JsonProperty
  public String getBootstrapServers() {
    return bootstrapServers;
  }

  @JsonProperty
  public void setBootstrapServers(String bootstrapServers) {
    this.bootstrapServers = bootstrapServers;
  }

  @JsonProperty
  public int getPartitions() {
    return partitions;
  }

  @JsonProperty
  public void setPartitions(int partitions) {
    this.partitions = partitions;
  }

  @JsonProperty
  public short getReplicationFactor() {
    return replicationFactor;
  }

  @JsonProperty
  public void setReplicationFactor(short replicationFactor) {
    this.replicationFactor = replicationFactor;
  }

  @JsonProperty
  public int getMinInsyncReplicas() {
    return minInsyncReplicas;
  }

  @JsonProperty
  public void setMinInsyncReplicas(int minInsyncReplicas) {
    this.minInsyncReplicas = minInsyncReplicas;
  }

  @JsonProperty
  public long getStartupTimeoutSeconds() {
    return startupTimeoutSeconds;
  }

  @JsonProperty
  public void setStartupTimeoutSeconds(long startupTimeoutSeconds) {
    this.startupTimeoutSeconds = startupTimeoutSeconds;
  }

  @JsonProperty
  public Map<String, String> getClientOverrides() {
    return clientOverrides;
  }

  @JsonProperty
  public void setClientOverrides(Map<String, String> clientOverrides) {
    this.clientOverrides = clientOverrides == null ? new HashMap<>() : clientOverrides;
  }

  public Duration startupTimeout() {
    return Duration.ofSeconds(startupTimeoutSeconds);
  }

  /** The basic Kafka client settings: where the brokers are, plus any overrides. */
  public Properties baseProperties() {
    Properties props = new Properties();
    props.put("bootstrap.servers", bootstrapServers);
    return props;
  }

  /** Adds the overrides last, so an operator can change any setting made in code. */
  public Properties withOverrides(Properties props) {
    props.putAll(clientOverrides);
    return props;
  }
}
