package io.avian.aggregator;

import io.avian.common.KafkaSettings;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.common.config.ConfigResource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Compaction settings for the changelog topics behind the aggregator's state stores.
 *
 * After a restart, a task replays its changelog before it processes anything, including clear
 * markers. Kafka's defaults never compact the newest 7 days of a changelog and keep tombstones for
 * 24 hours, so the replay grows with every record ever counted (the history-pending store writes
 * and then deletes a key for every 10-second bucket). These settings let compaction run every 10
 * minutes and drop tombstones after 10 minutes, so a replay reads roughly the current state and
 * the last few minutes. A replay is far shorter than 10 minutes, so it always sees the tombstones.
 */
final class ChangelogSettings {
  private static final Logger LOG = LoggerFactory.getLogger(ChangelogSettings.class);

  /** Topic settings for every changelog (applied when Kafka Streams creates it). */
  static final Map<String, String> CONFIGS = Map.of(
      "segment.ms", "600000",
      "min.cleanable.dirty.ratio", "0.1",
      "delete.retention.ms", "600000");

  private ChangelogSettings() {}

  /**
   * Applies CONFIGS to changelog topics that already exist (Kafka Streams only sets them when it
   * creates a topic). Setting a value it already has changes nothing, so this runs at every start.
   * A failure is logged, not thrown: the aggregator works either way, only restarts are slower.
   */
  static void applyToExisting(KafkaSettings kafka, String applicationId) {
    try (Admin admin = Admin.create(kafka.withOverrides(kafka.baseProperties()))) {
      List<String> changelogs = admin.listTopics().names().get(30, TimeUnit.SECONDS).stream()
          .filter(n -> n.startsWith(applicationId + "-") && n.endsWith("-changelog")).toList();
      Map<ConfigResource, java.util.Collection<AlterConfigOp>> ops = new HashMap<>();
      for (String topic : changelogs) {
        List<AlterConfigOp> set = new ArrayList<>();
        CONFIGS.forEach((k, v) -> set.add(new AlterConfigOp(new ConfigEntry(k, v),
            AlterConfigOp.OpType.SET)));
        ops.put(new ConfigResource(ConfigResource.Type.TOPIC, topic), set);
      }
      if (!ops.isEmpty()) {
        admin.incrementalAlterConfigs(ops).all().get(30, TimeUnit.SECONDS);
      }
      LOG.info("Changelog compaction settings applied to {} existing topic(s)", changelogs.size());
    } catch (Exception e) {
      LOG.warn("Could not apply changelog compaction settings; restarts may restore slowly", e);
    }
  }
}
