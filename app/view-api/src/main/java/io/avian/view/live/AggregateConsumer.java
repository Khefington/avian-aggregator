package io.avian.view.live;

import io.avian.common.KafkaSettings;
import io.avian.common.Topics;
import io.avian.common.model.AggEvent;
import io.avian.common.serde.JsonSerde;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.stream.Stream;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reads every partition of the four aggregate topics, from the beginning, into an AggregateView. It
 * doesn't join a consumer group or commit offsets (save its place), so every instance of the view
 * (and every restart) reads everything and ends up with exactly the same map.
 */
final class AggregateConsumer {
  private static final Logger LOG = LoggerFactory.getLogger(AggregateView.class);

  private final AggregateView view;
  private final KafkaConsumer<String, byte[]> consumer;
  private final Deserializer<AggEvent> deser = JsonSerde.of(AggEvent.class).deserializer();
  private Thread thread;
  private volatile boolean running;
  private volatile boolean caughtUp;
  private volatile int partitionCount;

  AggregateConsumer(KafkaSettings kafka, String instanceId, AggregateView view) {
    this.view = view;
    Properties p = kafka.baseProperties();
    p.put(ConsumerConfig.CLIENT_ID_CONFIG, "avian-view-" + instanceId);
    // Only read committed transactions (read_committed isolation). Otherwise totals from a crashed
    // aggregator's cancelled work would appear on the map.
    p.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
    p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
    p.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "5000");
    p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
    this.consumer = new KafkaConsumer<>(kafka.withOverrides(p));
  }

  void start() {
    running = true;
    thread = new Thread(this::run, "aggregate-view");
    thread.setDaemon(true);
    thread.start();
  }

  void stop() {
    running = false;
    consumer.wakeup();
    if (thread != null) {
      try {
        thread.join(5000);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }

  boolean running() {
    return running;
  }

  boolean caughtUp() {
    return caughtUp;
  }

  int partitionCount() {
    return partitionCount;
  }

  private void run() {
    try {
      List<TopicPartition> parts = Stream.of(Topics.AGG, Topics.EFFORT_AGG, Topics.TRACKS_AGG,
              Topics.ZONES_AGG)
          .flatMap(t -> consumer.partitionsFor(t).stream())
          .map(pi -> new TopicPartition(pi.topic(), pi.partition())).toList();
      partitionCount = parts.size();
      consumer.assign(parts);
      consumer.seekToBeginning(parts);
      Map<TopicPartition, Long> end = consumer.endOffsets(parts);
      LOG.info("Replaying the aggregate topics ({} partitions)", parts.size());

      while (running) {
        for (ConsumerRecord<String, byte[]> r : consumer.poll(Duration.ofMillis(200))) {
          view.apply(r.topic(), r.key(), deser.deserialize(r.topic(), r.value()));
        }
        if (!caughtUp && parts.stream().allMatch(tp -> consumer.position(tp) >= end.get(tp))) {
          caughtUp = true;
          LOG.info("Caught up: {} cell/species keys, {} effort cells", view.cells().size(),
              view.effort().size());
        }
      }
    } catch (WakeupException e) {
      // the program is shutting down
    } catch (RuntimeException e) {
      LOG.error("Aggregate view consumer died", e);
      running = false;
    } finally {
      consumer.close();
    }
  }
}
