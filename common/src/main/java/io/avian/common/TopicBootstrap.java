package io.avian.common;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.errors.TopicExistsException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Creates the application's topics if they are missing, and waits for the cluster to be reachable.
 *
 * <p>Docker Swarm ignores {@code depends_on}, so every service calls this at startup instead of
 * relying on start order. Creating a topic that already exists is a no-op, so it is safe for several
 * replicas to race here.
 */
public final class TopicBootstrap {
  private static final Logger LOG = LoggerFactory.getLogger(TopicBootstrap.class);
  private static final String SEVEN_DAYS_MS = String.valueOf(Duration.ofDays(7).toMillis());

  private TopicBootstrap() {}

  public static List<NewTopic> definitions(KafkaSettings settings) {
    String minIsr = String.valueOf(settings.getMinInsyncReplicas());
    short rf = settings.getReplicationFactor();
    int partitions = settings.getPartitions();
    String rawRetention = String.valueOf(Duration.ofHours(settings.getRawRetentionHours()).toMillis());

    NewTopic raw =
        new NewTopic(Topics.RAW, partitions, rf)
            .configs(
                Map.of(
                    "cleanup.policy", "delete",
                    "retention.ms", rawRetention,
                    "min.insync.replicas", minIsr));

    NewTopic agg =
        new NewTopic(Topics.AGG, partitions, rf)
            .configs(
                Map.of(
                    "cleanup.policy", "compact",
                    "min.insync.replicas", minIsr,
                    // Compact reasonably soon so a fresh view-api replica replays few stale versions.
                    "segment.ms", String.valueOf(Duration.ofMinutes(10).toMillis()),
                    "min.cleanable.dirty.ratio", "0.2",
                    // Keep tombstones long enough for every view replica to observe them.
                    "delete.retention.ms", String.valueOf(Duration.ofHours(24).toMillis())));

    NewTopic ledger =
        new NewTopic(Topics.INGEST_LEDGER, 1, rf)
            .configs(
                Map.of(
                    "cleanup.policy", "compact,delete",
                    "retention.ms", SEVEN_DAYS_MS,
                    "min.insync.replicas", minIsr));

    NewTopic control =
        new NewTopic(Topics.CONTROL, 1, rf)
            .configs(Map.of("cleanup.policy", "compact", "min.insync.replicas", minIsr));

    NewTopic effortRaw =
        new NewTopic(Topics.EFFORT_RAW, partitions, rf)
            .configs(
                Map.of(
                    "cleanup.policy", "delete",
                    "retention.ms", rawRetention,
                    "min.insync.replicas", minIsr));

    NewTopic effortAgg =
        new NewTopic(Topics.EFFORT_AGG, partitions, rf)
            .configs(
                Map.of(
                    "cleanup.policy", "compact",
                    "min.insync.replicas", minIsr,
                    "segment.ms", String.valueOf(Duration.ofMinutes(10).toMillis()),
                    "min.cleanable.dirty.ratio", "0.2",
                    "delete.retention.ms", String.valueOf(Duration.ofHours(24).toMillis())));

    NewTopic history =
        new NewTopic(Topics.HISTORY, partitions, rf)
            .configs(
                Map.of(
                    "cleanup.policy", "delete",
                    // One day of history was the requirement; one extra hour avoids an edge gap.
                    "retention.ms", String.valueOf(Duration.ofHours(25).toMillis()),
                    "segment.ms", String.valueOf(Duration.ofHours(1).toMillis()),
                    "min.insync.replicas", minIsr));

    NewTopic tracksRaw =
        new NewTopic(Topics.TRACKS_RAW, partitions, rf)
            .configs(
                Map.of(
                    "cleanup.policy", "delete",
                    "retention.ms", rawRetention,
                    "min.insync.replicas", minIsr));

    NewTopic tracksAgg =
        new NewTopic(Topics.TRACKS_AGG, partitions, rf)
            .configs(
                Map.of(
                    "cleanup.policy", "compact",
                    "min.insync.replicas", minIsr,
                    "segment.ms", String.valueOf(Duration.ofMinutes(10).toMillis()),
                    "min.cleanable.dirty.ratio", "0.2",
                    "delete.retention.ms", String.valueOf(Duration.ofHours(24).toMillis())));

    return List.of(raw, agg, ledger, control, effortRaw, effortAgg, history, tracksRaw, tracksAgg);
  }

  /** Blocks until the cluster answers and all topics exist, or throws after the startup timeout. */
  public static void ensureTopics(KafkaSettings settings) {
    Instant deadline = Instant.now().plus(settings.startupTimeout());
    Properties props = settings.withOverrides(settings.baseProperties());
    props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "10000");
    props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "15000");

    long backoffMs = 1000;
    while (true) {
      try (Admin admin = Admin.create(props)) {
        createMissing(admin, definitions(settings));
        checkPartitionCounts(admin, settings);
        applyQuotas(admin, settings);
        return;
      } catch (PartitionMismatch e) {
        throw e; // configuration error: retrying can't fix it
      } catch (Exception e) {
        if (Instant.now().isAfter(deadline)) {
          throw new IllegalStateException(
              "Kafka not ready after " + settings.getStartupTimeoutSeconds() + "s", e);
        }
        LOG.info("Waiting for Kafka at {} ({}); retrying in {} ms",
            settings.getBootstrapServers(), rootMessage(e), backoffMs);
        sleep(backoffMs);
        backoffMs = Math.min(backoffMs * 2, 10_000);
      }
    }
  }

  private static void createMissing(Admin admin, List<NewTopic> topics)
      throws ExecutionException, InterruptedException {
    Set<String> existing = admin.listTopics().names().get();
    List<NewTopic> missing = topics.stream().filter(t -> !existing.contains(t.name())).toList();
    if (missing.isEmpty()) {
      return;
    }
    try {
      admin.createTopics(missing).all().get();
      missing.forEach(t -> LOG.info("Created topic {} ({} partitions, RF {})",
          t.name(), t.numPartitions(), t.replicationFactor()));
    } catch (ExecutionException e) {
      if (!(e.getCause() instanceof TopicExistsException)) {
        throw e;
      }
      LOG.info("Topic created concurrently by another replica: {}", e.getCause().getMessage());
    }
  }

  private static void checkPartitionCounts(Admin admin, KafkaSettings settings)
      throws ExecutionException, InterruptedException {
    Map<String, TopicDescription> described = admin.describeTopics(List.of(Topics.RAW, Topics.AGG,
        Topics.EFFORT_RAW, Topics.EFFORT_AGG, Topics.HISTORY, Topics.TRACKS_RAW, Topics.TRACKS_AGG))
        .allTopicNames().get();
    for (Map.Entry<String, TopicDescription> e : described.entrySet()) {
      int actual = e.getValue().partitions().size();
      if (actual != settings.getPartitions()) {
        // Never auto-fix: keys are hashed by partition count, so changing it on live topics would
        // split counts across partitions, and Kafka Streams' state no longer lines up.
        throw new PartitionMismatch("Topic " + e.getKey() + " has " + actual + " partitions but "
            + "the configuration says " + settings.getPartitions() + ". The partition count is fixed "
            + "when topics are created; to change it, start over with "
            + "`ansible-playbook repartition.yml -e confirm_wipe=yes` (this deletes all data).");
      }
    }
  }

  /** Thrown (and not retried) when existing topics don't have the configured partition count. */
  public static final class PartitionMismatch extends IllegalStateException {
    PartitionMismatch(String message) {
      super(message);
    }
  }

  /**
   * Network caps: default client quotas (every client id) for produce and fetch bytes per second.
   * 0 removes the quota. Idempotent, so every service can apply it at startup.
   */
  static void applyQuotas(Admin admin, KafkaSettings settings)
      throws ExecutionException, InterruptedException {
    long produce = settings.getQuotaProducerBytesPerSec();
    long consume = settings.getQuotaConsumerBytesPerSec();
    org.apache.kafka.common.quota.ClientQuotaEntity anyClient =
        new org.apache.kafka.common.quota.ClientQuotaEntity(java.util.Collections.singletonMap(
            org.apache.kafka.common.quota.ClientQuotaEntity.CLIENT_ID, null));
    List<org.apache.kafka.common.quota.ClientQuotaAlteration.Op> ops = List.of(
        new org.apache.kafka.common.quota.ClientQuotaAlteration.Op("producer_byte_rate",
            produce > 0 ? (double) produce : null),
        new org.apache.kafka.common.quota.ClientQuotaAlteration.Op("consumer_byte_rate",
            consume > 0 ? (double) consume : null));
    admin.alterClientQuotas(List.of(
        new org.apache.kafka.common.quota.ClientQuotaAlteration(anyClient, ops))).all().get();
    if (produce > 0 || consume > 0) {
      LOG.info("Kafka client quotas (bytes/s per client, per broker): produce {}, fetch {}",
          produce > 0 ? produce : "unlimited", consume > 0 ? consume : "unlimited");
    }
  }

  private static String rootMessage(Throwable t) {
    Throwable root = t;
    while (root.getCause() != null) {
      root = root.getCause();
    }
    return root.getClass().getSimpleName() + ": " + root.getMessage();
  }

  private static void sleep(long ms) {
    try {
      Thread.sleep(ms);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("Interrupted while waiting for Kafka", e);
    }
  }
}
