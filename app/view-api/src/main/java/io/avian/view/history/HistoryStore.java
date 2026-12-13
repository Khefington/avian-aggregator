package io.avian.view.history;

import io.avian.common.KafkaSettings;
import io.avian.common.Topics;
import io.avian.common.model.HistoryEvent;
import io.avian.common.serde.JsonSerde;
import io.avian.view.ViewConfiguration;
import io.avian.view.payload.HistoricalMap;
import io.avian.view.payload.Timeline;
import io.dropwizard.lifecycle.Managed;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 24 hours of map history, by arrival time, in an embedded DuckDB database.
 *
 * <p>The aggregator writes 10-second bucket <em>deltas</em> to {@code avian.history} inside its
 * exactly-once transactions. This store reads them with {@code read_committed} and sums them per
 * (generation, bucket, cell, species) ({@link HistoryWriter}); {@link HistoryQueries} answers "the
 * map at time T" and the scrubber's timeline.
 *
 * <p>Each view replica rebuilds its own copy from the topic at startup (the topic keeps 25 hours),
 * like the live map. Clears are kept as markers, so scrubbing back past a Clear shows the old,
 * archived map. A Clear that retains species writes CARRY records: the retained totals the new
 * generation starts from, so the map at any time in it is "carried + buckets so far".
 */
public final class HistoryStore implements Managed {
  private static final Logger LOG = LoggerFactory.getLogger(HistoryStore.class);

  private final ViewConfiguration cfg;
  private final Deserializer<HistoryEvent> deser = JsonSerde.of(HistoryEvent.class).deserializer();
  private HistoryDatabase db;
  private HistoryWriter writer;
  private HistoryQueries queries;
  private KafkaConsumer<String, byte[]> consumer;
  private Thread thread;
  private volatile boolean running;
  private volatile boolean caughtUp;
  private volatile long lastPruneMs;

  public HistoryStore(ViewConfiguration cfg) {
    this.cfg = cfg;
  }

  public long retentionMs() {
    return Duration.ofHours(cfg.getHistoryRetentionHours()).toMillis();
  }

  @Override
  public void start() throws Exception {
    db = HistoryDatabase.create(cfg);
    writer = new HistoryWriter(db);
    queries = new HistoryQueries(db);
    KafkaSettings kafka = cfg.getKafka();
    Properties p = kafka.baseProperties();
    p.put(ConsumerConfig.CLIENT_ID_CONFIG, "avian-history-" + cfg.getInstanceId());
    p.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
    p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
    p.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "20000");
    p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
    consumer = new KafkaConsumer<>(kafka.withOverrides(p));
    running = true;
    thread = new Thread(this::run, "history-store");
    thread.setDaemon(true);
    thread.start();
  }

  @Override
  public void stop() throws SQLException {
    running = false;
    if (consumer != null) {
      consumer.wakeup();
    }
    if (thread != null) {
      try {
        thread.join(5000);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
    if (db != null) {
      db.close();
    }
  }

  public boolean caughtUp() {
    return caughtUp;
  }

  public boolean isHealthy() {
    return running;
  }

  /** The map as it was at {@code atMs} (arrival time). */
  public HistoricalMap mapAt(long atMs, long currentGeneration) throws SQLException {
    return queries.mapAt(atMs, currentGeneration);
  }

  /**
   * Activity and Clear markers across [fromMs, toMs] in about {@code points} steps.
   *
   * @param fit start the axis just before the first activity or Clear in range
   */
  public Timeline timeline(long fromMs, long toMs, int points, boolean fit) throws SQLException {
    return queries.timeline(fromMs, toMs, points, fit, caughtUp);
  }

  private void run() {
    try {
      List<TopicPartition> parts = consumer.partitionsFor(Topics.HISTORY).stream()
          .map(pi -> new TopicPartition(pi.topic(), pi.partition())).toList();
      consumer.assign(parts);
      consumer.seekToBeginning(parts);
      Map<TopicPartition, Long> end = consumer.endOffsets(parts);
      while (running) {
        ConsumerRecords<String, byte[]> batch = consumer.poll(Duration.ofMillis(250));
        if (!batch.isEmpty()) {
          ingest(batch);
        }
        if (!caughtUp && parts.stream().allMatch(tp -> consumer.position(tp) >= end.get(tp))) {
          caughtUp = true;
          LOG.info("History caught up");
        }
        if (System.currentTimeMillis() - lastPruneMs > Duration.ofMinutes(5).toMillis()) {
          lastPruneMs = System.currentTimeMillis();
          writer.prune(lastPruneMs - retentionMs());
        }
      }
    } catch (WakeupException e) {
      // shutting down
    } catch (Exception e) {
      LOG.error("History consumer died", e);
      running = false;
    } finally {
      consumer.close();
    }
  }

  /** Sums the batch's deltas in memory first, then one batched upsert per table. */
  private void ingest(ConsumerRecords<String, byte[]> records) throws SQLException {
    HistoryBatch batch = new HistoryBatch();
    long cutoff = System.currentTimeMillis() - retentionMs();
    for (ConsumerRecord<String, byte[]> r : records) {
      HistoryEvent e = deser.deserialize(r.topic(), r.value());
      if (e != null && e.type() != null) {
        batch.add(e, cutoff);
      }
    }
    writer.write(batch);
  }
}
