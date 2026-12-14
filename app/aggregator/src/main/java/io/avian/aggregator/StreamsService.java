package io.avian.aggregator;

import io.avian.common.ControlFollower;
import io.avian.common.TopicBootstrap;
import io.dropwizard.lifecycle.Managed;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.TreeSet;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.errors.LogAndContinueExceptionHandler;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Starts and stops the Kafka Streams counting engine together with the rest of the service. */
public final class StreamsService implements Managed {
  private static final Logger LOG = LoggerFactory.getLogger(StreamsService.class);

  private final AggregatorConfiguration cfg;
  private KafkaStreams streams;
  // The clears committed so far, so counters can skip records a clear is about to erase.
  private ControlFollower control;

  public StreamsService(AggregatorConfiguration cfg) {
    this.cfg = cfg;
  }

  static Properties streamsProps(AggregatorConfiguration cfg) {
    Properties properties = cfg.getKafka().baseProperties();
    properties.put(StreamsConfig.APPLICATION_ID_CONFIG, cfg.getApplicationId());
    properties.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
    properties.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, (int) cfg.getKafka().getReplicationFactor());
    properties.put(StreamsConfig.NUM_STANDBY_REPLICAS_CONFIG, cfg.getStandbyReplicas());
    properties.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, cfg.getStreamThreads());
    properties.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, cfg.getCommitIntervalMs());
    properties.put(StreamsConfig.STATE_DIR_CONFIG, cfg.getStateDir());
    // one fixed-size RocksDB cache for the whole aggregator (see BoundedRocksDb)
    properties.put(StreamsConfig.ROCKSDB_CONFIG_SETTER_CLASS_CONFIG, BoundedRocksDb.class.getName());
    // collect repeated updates to a key between commits and save them once
    properties.put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, 8L * 1024 * 1024);
    // skip a record that can't be read instead of stopping all counting
    properties.put(StreamsConfig.DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG,
        LogAndContinueExceptionHandler.class.getName());
    properties.put(StreamsConfig.consumerPrefix(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG), "earliest");
    // Notice a stopped aggregator in about 10 s instead of the default 45 s, so another takes over
    // quickly.
    properties.put(StreamsConfig.consumerPrefix(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG), 10_000);
    properties.put(StreamsConfig.consumerPrefix(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG), 2_000);
    properties.put(StreamsConfig.producerPrefix(ProducerConfig.LINGER_MS_CONFIG), 5);
    properties.put(StreamsConfig.producerPrefix(ProducerConfig.COMPRESSION_TYPE_CONFIG), "lz4");
    // The aggregator's own backup topics need the same number of in-sync brokers, so losing one
    // broker loses no totals.
    properties.put(StreamsConfig.topicPrefix("min.insync.replicas"),
        String.valueOf(cfg.getKafka().getMinInsyncReplicas()));
    properties.putAll(cfg.getKafka().getClientOverrides());
    properties.putAll(cfg.getStreamsOverrides());
    return properties;
  }

  @Override
  public void start() {
    TopicBootstrap.ensureTopics(cfg.getKafka());
    ChangelogSettings.applyToExisting(cfg.getKafka(), cfg.getApplicationId());
    control = new ControlFollower(cfg.getKafka(), "aggregator").start();
    streams = new KafkaStreams(AggregatorTopology.build(control::chain), streamsProps(cfg));
    streams.setUncaughtExceptionHandler(e -> {
      LOG.error("Stream thread died; replacing it", e);
      return StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.REPLACE_THREAD;
    });
    streams.setStateListener((now, before) -> {
      LOG.info("Streams state {} -> {}", before, now);
      if (now == KafkaStreams.State.RUNNING) {
        LOG.info("This replica owns raw partitions {}", activePartitions());
      }
    });
    streams.start();
  }

  @Override
  public void stop() {
    if (streams != null) {
      streams.close(Duration.ofSeconds(30));
    }
    if (control != null) {
      control.close();
    }
  }

  public KafkaStreams.State state() {
    return streams == null ? KafkaStreams.State.CREATED : streams.state();
  }

  /**
   * The partitions this aggregator instance is counting right now. Shows how the work is split
   * between instances.
   */
  public List<Integer> activePartitions() {
    TreeSet<Integer> parts = new TreeSet<>();
    if (streams != null) {
      streams.metadataForLocalThreads().forEach(t -> t.activeTasks().forEach(task ->
          task.topicPartitions().stream().map(TopicPartition::partition).forEach(parts::add)));
    }
    return List.copyOf(parts);
  }

  public List<Integer> standbyPartitions() {
    TreeSet<Integer> parts = new TreeSet<>();
    if (streams != null) {
      streams.metadataForLocalThreads().forEach(t -> t.standbyTasks().forEach(task ->
          task.topicPartitions().stream().map(TopicPartition::partition).forEach(parts::add)));
    }
    return List.copyOf(parts);
  }
}
