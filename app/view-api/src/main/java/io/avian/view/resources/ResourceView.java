package io.avian.view.resources;

import io.avian.common.KafkaSettings;
import io.avian.common.Topics;
import io.avian.common.metrics.ResourceSample;
import io.avian.common.serde.JsonSerde;
import io.avian.view.ViewConfiguration;
import io.avian.view.payload.ResourceSummary;
import io.dropwizard.lifecycle.Managed;
import java.time.Duration;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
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
 * Keeps the latest CPU/memory sample from every service (read from avian.metrics) and every 2
 * seconds sends a summary to the browsers.
 */
public final class ResourceView implements Managed {
  private static final Logger LOG = LoggerFactory.getLogger(ResourceView.class);
  /** Older samples are from services that have stopped, so they are left out. */
  static final long STALE_MS = 10_000;

  private final ViewConfiguration cfg;
  private final Consumer<ResourceSummary> publish;
  private final Map<String, ResourceSample> latest = new ConcurrentHashMap<>();
  private final Deserializer<ResourceSample> deser =
      JsonSerde.of(ResourceSample.class).deserializer();
  private KafkaConsumer<String, byte[]> consumer;
  private Thread thread;
  private volatile boolean running;

  public ResourceView(ViewConfiguration cfg, Consumer<ResourceSummary> publish) {
    this.cfg = cfg;
    this.publish = publish;
  }

  @Override
  public void start() {
    KafkaSettings kafka = cfg.getKafka();
    Properties p = kafka.baseProperties();
    p.put(ConsumerConfig.CLIENT_ID_CONFIG, "avian-resources-" + cfg.getInstanceId());
    p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
    p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
    consumer = new KafkaConsumer<>(kafka.withOverrides(p));
    running = true;
    thread = new Thread(this::run, "resource-view");
    thread.setDaemon(true);
    thread.start();
  }

  @Override
  public void stop() throws InterruptedException {
    running = false;
    if (consumer != null) {
      consumer.wakeup();
    }
    if (thread != null) {
      thread.join(5000);
    }
  }

  /** The current totals for the services and their machines. */
  public ResourceSummary summary(long nowMs) {
    return ResourceTotals.of(nowMs, latest.values().stream()
        .filter(s -> s.atMs() >= nowMs - STALE_MS)
        .sorted(Comparator.comparing(ResourceSample::service).thenComparing(ResourceSample::instance))
        .toList());
  }

  private void run() {
    try {
      List<TopicPartition> parts = consumer.partitionsFor(Topics.METRICS).stream()
          .map(pi -> new TopicPartition(pi.topic(), pi.partition())).toList();
      consumer.assign(parts);
      consumer.seekToBeginning(parts);
      long lastPublish = 0;
      while (running) {
        for (ConsumerRecord<String, byte[]> r : consumer.poll(Duration.ofMillis(250))) {
          ResourceSample s = r.value() == null ? null : deser.deserialize(r.topic(), r.value());
          if (s != null) {
            latest.put(r.key(), s);
          }
        }
        long now = System.currentTimeMillis();
        if (now - lastPublish >= 2_000) {
          lastPublish = now;
          publish.accept(summary(now));
        }
      }
    } catch (WakeupException e) {
      // the program is shutting down
    } catch (RuntimeException e) {
      LOG.warn("Resource consumer stopped; the top bar's CPU and memory won't update", e);
    } finally {
      consumer.close();
    }
  }
}
