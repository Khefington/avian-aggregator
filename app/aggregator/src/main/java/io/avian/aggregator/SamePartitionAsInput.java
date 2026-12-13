package io.avian.aggregator;

import io.avian.common.model.AggKey;
import io.avian.common.model.HistoryEvent;
import io.avian.common.model.HistoryEventType;
import java.nio.charset.StandardCharsets;
import java.util.Optional;
import java.util.Set;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.streams.processor.StreamPartitioner;

/**
 * Sends a history record to the same partition number its input came from: it hashes the input key
 * ({@code cell|species} or {@code cell}) the way the default partitioner did on the raw topic.
 *
 * <p>Why it matters: under exactly-once, every commit writes a transaction marker to each partition
 * the task touched. Hashing the full history key would spread one task's history over all 12
 * partitions and triple the markers per commit. Keeping it on one partition keeps transactions
 * narrow.
 */
final class SamePartitionAsInput implements StreamPartitioner<String, Object> {

  @Override
  public Optional<Set<Integer>> partitions(String topic, String key, Object value, int n) {
    if (!(value instanceof HistoryEvent e) || e.cell() == null) {
      return Optional.empty(); // reset markers: default partitioning, they're rare
    }
    String inputKey = e.type() == HistoryEventType.EFFORT ? e.cell() : AggKey.of(e.cell(), e.species());
    byte[] bytes = inputKey.getBytes(StandardCharsets.UTF_8);
    return Optional.of(Set.of(Utils.toPositive(Utils.murmur2(bytes)) % n));
  }
}
