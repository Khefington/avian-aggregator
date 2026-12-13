package io.avian.common;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotEmpty;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

/** Kafka connection and topic-layout settings, bound from each service's YAML config. */
public class KafkaSettings {

  @NotEmpty private String bootstrapServers = "localhost:9092";

  /** Partition count for the raw and aggregate topics. This is the ceiling on aggregator replicas. */
  @Min(1) private int partitions = 12;

  @Min(1) private short replicationFactor = 3;

  @Min(1) private int minInsyncReplicas = 2;

  /** How long a service waits for the cluster at startup before giving up (Swarm restarts it). */
  private long startupTimeoutSeconds = 300;

  /** Extra client properties merged last, for tuning without a rebuild. */
  private Map<String, String> clientOverrides = new HashMap<>();

  /** How long raw input (sightings, effort, fixes) is kept in Kafka. */
  @Min(1) private long rawRetentionHours = 168;

  /**
   * Network caps as Kafka client quotas, applied as the default for every client id: bytes per
   * second per client, enforced by each broker (so a client talking to 3 brokers can move up to 3x).
   * 0 = unlimited (the quota is removed).
   */
  @Min(0) private long quotaProducerBytesPerSec;

  @Min(0) private long quotaConsumerBytesPerSec;

  /** Confluent Schema Registry base URL; empty = don't register schemas. */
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

  /** Base client properties: bootstrap servers plus any overrides. */
  public Properties baseProperties() {
    Properties props = new Properties();
    props.put("bootstrap.servers", bootstrapServers);
    return props;
  }

  /** Applies overrides last so operators can tune anything set in code. */
  public Properties withOverrides(Properties props) {
    props.putAll(clientOverrides);
    return props;
  }
}
