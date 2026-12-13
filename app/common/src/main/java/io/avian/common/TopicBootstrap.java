package io.avian.common;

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

  private TopicBootstrap() {}

  /** Blocks until the cluster answers and all topics exist, or throws after the startup timeout. */
  public static void ensureTopics(KafkaSettings settings) {
    Instant deadline = Instant.now().plus(settings.startupTimeout());
    Properties props = settings.withOverrides(settings.baseProperties());
    props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "10000");
    props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "15000");

    long backoffMs = 1000;
    while (true) {
      try (Admin admin = Admin.create(props)) {
        createMissing(admin, TopicDefinitions.all(settings));
        checkPartitionCounts(admin, settings);
        ClientQuotas.apply(admin, settings);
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
        Topics.EFFORT_RAW, Topics.EFFORT_AGG, Topics.HISTORY, Topics.TRACKS_RAW, Topics.TRACKS_AGG,
        Topics.ZONES_RAW, Topics.ZONES_AGG))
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
