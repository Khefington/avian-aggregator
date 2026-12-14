package io.avian.common;

import io.avian.common.model.ResetChain;
import io.avian.common.model.ResetMarker;
import io.avian.common.serde.JsonSerde;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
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
 * Keeps track of the latest Clear by reading avian.control. A Clear only shows up here once its
 * markers have been written into every partition of every raw topic, so when this class reports a
 * Clear, it has fully taken effect.
 */
public final class ControlFollower implements AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(ControlFollower.class);

  private final KafkaConsumer<String, byte[]> consumer;
  private final Deserializer<ResetMarker> deser = JsonSerde.of(ResetMarker.class).deserializer();
  private final CountDownLatch caughtUp = new CountDownLatch(1);
  private final Thread thread;

  private volatile ResetMarker latest;
  private volatile ResetChain chain = ResetChain.empty();
  private volatile long observedAtLocalMs;
  private volatile boolean running = true;

  public ControlFollower(KafkaSettings settings, String clientIdSuffix) {
    Properties props = settings.withOverrides(settings.baseProperties());
    props.put(ConsumerConfig.CLIENT_ID_CONFIG, "avian-control-" + clientIdSuffix);
    props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
    props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
    props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
        ByteArrayDeserializer.class.getName());
    this.consumer = new KafkaConsumer<>(props);
    this.thread = new Thread(this::run, "control-follower");
    this.thread.setDaemon(true);
  }

  public ControlFollower start() {
    thread.start();
    return this;
  }

  /**
   * Waits until all earlier Clears have been read, so callers start out knowing the real latest
   * Clear.
   */
  public void awaitCaughtUp(Duration timeout) throws InterruptedException {
    if (!caughtUp.await(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
      throw new IllegalStateException("Timed out reading " + Topics.CONTROL);
    }
  }

  /** The id of the latest Clear, or 0 if the app has never been cleared. */
  public long currentResetId() {
    ResetMarker m = latest;
    return m == null ? 0L : m.resetId();
  }

  /** The latest Clear, or null if the app has never been cleared. */
  public ResetMarker latest() {
    return latest;
  }

  /**
   * Every Clear seen, oldest first. Used to decide whether a record sent before a Clear still
   * counts.
   */
  public ResetChain chain() {
    return chain;
  }

  /** When (this machine's clock, ms) this program first saw the current Clear. */
  public long observedAtLocalMs() {
    return observedAtLocalMs;
  }

  private void run() {
    try {
      TopicPartition tp = new TopicPartition(Topics.CONTROL, 0);
      consumer.assign(List.of(tp));
      consumer.seekToBeginning(List.of(tp));
      Map<TopicPartition, Long> end = consumer.endOffsets(List.of(tp));
      while (running) {
        for (ConsumerRecord<String, byte[]> r : consumer.poll(Duration.ofMillis(200))) {
          if (Topics.isControlReset(r.key()) && r.value() != null) {
            ResetMarker m = deser.deserialize(r.topic(), r.value());
            if (latest == null || latest.resetId() != m.resetId()) {
              chain = chain.append(m);
              latest = m;
              observedAtLocalMs = System.currentTimeMillis();
              LOG.info("Observed reset {} (requested by {}, retaining {})", m.resetId(),
                  m.requestedBy(), m.retainSpecies().isEmpty() ? "nothing" : m.retainSpecies());
            }
          }
        }
        if (caughtUp.getCount() > 0 && consumer.position(tp) >= end.get(tp)) {
          caughtUp.countDown();
        }
      }
    } catch (WakeupException e) {
      // the program is shutting down
    } catch (RuntimeException e) {
      LOG.error("Control follower stopped", e);
    } finally {
      consumer.close();
    }
  }

  @Override
  public void close() {
    running = false;
    consumer.wakeup();
    try {
      thread.join(5000);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
