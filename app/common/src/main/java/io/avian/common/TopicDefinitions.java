package io.avian.common;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.admin.NewTopic;

/** The application's topics and their settings, as created by {@link TopicBootstrap}. */
public final class TopicDefinitions {
  private static final String SEVEN_DAYS_MS = String.valueOf(Duration.ofDays(7).toMillis());

  private TopicDefinitions() {}

  /** Every topic the application uses, with its partitions, replication and retention. */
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

    NewTopic zonesRaw = new NewTopic(Topics.ZONES_RAW, partitions, rf).configs(Map.of(
        "cleanup.policy", "delete", "retention.ms", rawRetention, "min.insync.replicas", minIsr));
    NewTopic zonesAgg = new NewTopic(Topics.ZONES_AGG, partitions, rf).configs(Map.of(
        "cleanup.policy", "compact", "min.insync.replicas", minIsr,
        "segment.ms", String.valueOf(Duration.ofMinutes(10).toMillis()),
        "min.cleanable.dirty.ratio", "0.2",
        "delete.retention.ms", String.valueOf(Duration.ofHours(24).toMillis())));
    // Samples are only interesting for seconds: compacted to the latest per service, and dropped
    // after an hour so services that went away disappear.
    NewTopic metrics = new NewTopic(Topics.METRICS, 1, rf).configs(Map.of(
        "cleanup.policy", "compact,delete",
        "retention.ms", String.valueOf(Duration.ofHours(1).toMillis()),
        "segment.ms", String.valueOf(Duration.ofMinutes(10).toMillis())));

    return List.of(raw, agg, ledger, control, effortRaw, effortAgg, history, tracksRaw, tracksAgg,
        zonesRaw, zonesAgg, metrics);
  }
}
