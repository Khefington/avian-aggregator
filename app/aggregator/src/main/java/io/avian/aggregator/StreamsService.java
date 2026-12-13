package io.avian.aggregator;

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

/** Owns the KafkaStreams instance and ties it to Dropwizard's lifecycle. */
public final class StreamsService implements Managed {
  private static final Logger LOG = LoggerFactory.getLogger(StreamsService.class);

  private final AggregatorConfiguration cfg;
  private KafkaStreams streams;

  public StreamsService(AggregatorConfiguration cfg) {
    this.cfg = cfg;
  }

  static Properties streamsProps(AggregatorConfiguration cfg) {
    Properties p = cfg.getKafka().baseProperties();
    p.put(StreamsConfig.APPLICATION_ID_CONFIG, cfg.getApplicationId());
    p.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
    p.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, (int) cfg.getKafka().getReplicationFactor());
    p.put(StreamsConfig.NUM_STANDBY_REPLICAS_CONFIG, cfg.getStandbyReplicas());
    p.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, cfg.getStreamThreads());
    p.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, cfg.getCommitIntervalMs());
    p.put(StreamsConfig.STATE_DIR_CONFIG, cfg.getStateDir());
    // One bounded, shared RocksDB cache per process (see BoundedRocksDb): predictable native memory.
    p.put(StreamsConfig.ROCKSDB_CONFIG_SETTER_CLASS_CONFIG, BoundedRocksDb.class.getName());
    // The cache coalesces changelog writes per key between EOS commits; output is still per record.
    p.put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, 8L * 1024 * 1024);
    p.put(StreamsConfig.DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG,
        LogAndContinueExceptionHandler.class.getName()); // a malformed record must not halt counting
    p.put(StreamsConfig.consumerPrefix(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG), "earliest");
    // Detect a dead replica in ~10 s instead of the 45 s default, so failover fits the demo budget.
    p.put(StreamsConfig.consumerPrefix(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG), 10_000);
    p.put(StreamsConfig.consumerPrefix(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG), 2_000);
    p.put(StreamsConfig.producerPrefix(ProducerConfig.LINGER_MS_CONFIG), 5);
    p.put(StreamsConfig.producerPrefix(ProducerConfig.COMPRESSION_TYPE_CONFIG), "lz4");
    // Internal changelog topics inherit min ISR so a single broker loss can't lose state.
    p.put(StreamsConfig.topicPrefix("min.insync.replicas"),
        String.valueOf(cfg.getKafka().getMinInsyncReplicas()));
    p.putAll(cfg.getKafka().getClientOverrides());
    p.putAll(cfg.getStreamsOverrides());
    return p;
  }

  @Override
  public void start() {
    TopicBootstrap.ensureTopics(cfg.getKafka());
    streams = new KafkaStreams(AggregatorTopology.build(), streamsProps(cfg));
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
  }

  public KafkaStreams.State state() {
    return streams == null ? KafkaStreams.State.CREATED : streams.state();
  }

  /** Raw-topic partitions this replica is actively counting. Shows the scale-out split. */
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
