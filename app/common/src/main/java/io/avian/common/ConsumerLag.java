package io.avian.common;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.TopicPartition;

/**
 * Consumer lag (the backlog): how many records in some topics a consumer group hasn't committed as
 * processed yet. The same figure Kafka's own kafka-consumer-groups.sh reports.
 *
 * The count is offsets, so while transactions are open it also includes their transaction markers
 * (bookkeeping records, at most one per partition per transaction). It reads exactly 0 once the
 * group has caught up.
 */
public final class ConsumerLag {
  private static final long TIMEOUT_SECONDS = 8;

  private ConsumerLag() {}

  /**
   * The group's backlog across every partition of these topics, or null if Kafka didn't answer.
   *
   * @param partitions the partitions per topic (every topic here has the same count)
   */
  public static Long of(Admin admin, String groupId, List<String> topics, int partitions) {
    try {
      Map<TopicPartition, OffsetAndMetadata> committed = admin.listConsumerGroupOffsets(groupId)
          .partitionsToOffsetAndMetadata().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
      Map<TopicPartition, OffsetSpec> latest = new HashMap<>();
      Map<TopicPartition, OffsetSpec> earliest = new HashMap<>();
      for (String topic : topics) {
        for (int i = 0; i < partitions; i++) {
          latest.put(new TopicPartition(topic, i), OffsetSpec.latest());
          earliest.put(new TopicPartition(topic, i), OffsetSpec.earliest());
        }
      }
      // read_committed: records of transactions still open or aborted are not waiting work
      var ends = admin.listOffsets(latest, new ListOffsetsOptions(IsolationLevel.READ_COMMITTED))
          .all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
      var starts = admin.listOffsets(earliest).all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
      long total = 0;
      for (var e : ends.entrySet()) {
        OffsetAndMetadata c = committed.get(e.getKey());
        long from = c != null ? c.offset() : starts.get(e.getKey()).offset();
        total += Math.max(0, e.getValue().offset() - from);
      }
      return total;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return null;
    } catch (Exception e) {
      return null;
    }
  }
}
