package io.avian.common;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.admin.NewTopic;

/**
 * Every topic the app uses and its settings: partitions, replication factor (copies across
 * brokers), and how long records are kept.
 */
public final class TopicDefinitions {
  private static final String SEVEN_DAYS_MS = String.valueOf(Duration.ofDays(7).toMillis());

  private TopicDefinitions() {}

  /** The list of topics, as TopicBootstrap creates them. */
  public static List<NewTopic> all(KafkaSettings settings) {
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
                    // Tidy up old values within about 10 minutes, so a newly started view has
                    // little to skip over.
                    "segment.ms", String.valueOf(Duration.ofMinutes(10).toMillis()),
                    "min.cleanable.dirty.ratio", "0.2",
                    // Keep "removed" markers (tombstones) for a day, so every view sees them.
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
                    // The requirement is one day of history; one extra hour avoids a gap at the
                    // edge.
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

    NewTopic zonesRaw = new NewTopic(Topics.ZONES_RAW, partitions, rf).configs(Map.of(
        "cleanup.policy", "delete", "retention.ms", rawRetention, "min.insync.replicas", minIsr));
    NewTopic zonesAgg = new NewTopic(Topics.ZONES_AGG, partitions, rf).configs(Map.of(
        "cleanup.policy", "compact", "min.insync.replicas", minIsr,
        "segment.ms", String.valueOf(Duration.ofMinutes(10).toMillis()),
        "min.cleanable.dirty.ratio", "0.2",
        "delete.retention.ms", String.valueOf(Duration.ofHours(24).toMillis())));
    // A CPU/memory sample is only interesting for a few seconds: keep the latest per service, and
    // drop all of them after an hour, so services that stopped disappear.
    NewTopic metrics = new NewTopic(Topics.METRICS, 1, rf).configs(Map.of(
        "cleanup.policy", "compact,delete",
        "retention.ms", String.valueOf(Duration.ofHours(1).toMillis()),
        "segment.ms", String.valueOf(Duration.ofMinutes(10).toMillis())));

    return List.of(raw, agg, ledger, control, effortRaw, effortAgg, history, tracksRaw, tracksAgg,
        zonesRaw, zonesAgg, metrics);
  }
}
