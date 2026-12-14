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
 * Decides which lane of avian.history a history record goes to: the same lane number its report
 * came from.
 *
 * Why: with exactly-once, every commit writes a bookkeeping marker into each lane it wrote to.
 * Spreading one worker's history over all 12 lanes would multiply those markers; keeping it in one
 * lane keeps commits cheap.
 */
final class SamePartitionAsInput implements StreamPartitioner<String, Object> {

  @Override
  public Optional<Set<Integer>> partitions(String topic, String key, Object value, int n) {
    if (!(value instanceof HistoryEvent e) || e.cell() == null) {
      return Optional.empty();
    }
    String inputKey = e.type() == HistoryEventType.EFFORT ? e.cell() : AggKey.of(e.cell(), e.species());
    byte[] bytes = inputKey.getBytes(StandardCharsets.UTF_8);
    return Optional.of(Set.of(Utils.toPositive(Utils.murmur2(bytes)) % n));
  }
}
