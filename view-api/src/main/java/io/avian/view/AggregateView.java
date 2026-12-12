package io.avian.view;

import io.avian.common.ControlFollower;
import io.avian.common.KafkaSettings;
import io.avian.common.TopicBootstrap;
import io.avian.common.Topics;
import io.avian.common.model.AggEvent;
import io.avian.common.model.AggKey;
import io.avian.common.model.CellCount;
import io.avian.common.model.EffortCount;
import io.avian.common.serde.JsonSerde;
import io.dropwizard.lifecycle.Managed;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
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
 * The live map (sightings per cell and species, effort per cell), held in memory by every view
 * replica.
 *
 * <p>Each aggregator replica only holds counts for its own partitions. Rather than querying every
 * replica, each view replica reads <em>all</em> partitions of both compacted aggregate topics, so
 * every replica converges on identical state and a browser gets the same map whichever replica
 * answers. No consumer group: partitions are assigned manually and offsets never committed, so
 * every replica (and every restart) replays the compacted topics from the beginning.
 */
public final class AggregateView implements Managed {
  private static final Logger LOG = LoggerFactory.getLogger(AggregateView.class);

  private final ViewConfiguration cfg;
  private final Map<String, CellCount> cells = new ConcurrentHashMap<>();
  private final Map<String, EffortCount> effort = new ConcurrentHashMap<>();
  private final Set<String> dirtyCells = ConcurrentHashMap.newKeySet();
  private final Set<String> dirtyEffort = ConcurrentHashMap.newKeySet();
  private final Map<String, io.avian.common.model.Track> tracks = new ConcurrentHashMap<>();
  private final Set<String> dirtyTracks = ConcurrentHashMap.newKeySet();
  private final Map<String, Long> partitionResetIds = new ConcurrentHashMap<>();
  private final AtomicBoolean resetSinceLastDrain = new AtomicBoolean();
  private final Deserializer<AggEvent> deser = JsonSerde.of(AggEvent.class).deserializer();

  private KafkaConsumer<String, byte[]> consumer;
  private ControlFollower control;
  private Thread thread;
  private volatile boolean running;
  private volatile boolean caughtUp;
  private volatile int partitionCount;
  private volatile long lastUpdateAtMs;

  public AggregateView(ViewConfiguration cfg) {
    this.cfg = cfg;
  }

  @Override
  public void start() throws Exception {
    KafkaSettings kafka = cfg.getKafka();
    TopicBootstrap.ensureTopics(kafka);

    control = new ControlFollower(kafka, "view-" + cfg.getInstanceId()).start();
    control.awaitCaughtUp(kafka.startupTimeout());

    Properties p = kafka.baseProperties();
    p.put(ConsumerConfig.CLIENT_ID_CONFIG, "avian-view-" + cfg.getInstanceId());
    // Only see what the aggregator committed. Without this, a crashed aggregator's aborted output
    // would show up as phantom counts.
    p.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
    p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
    p.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "5000");
    p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
    consumer = new KafkaConsumer<>(kafka.withOverrides(p));

    running = true;
    thread = new Thread(this::run, "aggregate-view");
    thread.setDaemon(true);
    thread.start();
  }

  @Override
  public void stop() {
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
    if (control != null) {
      control.close();
    }
  }

  private void run() {
    try {
      List<TopicPartition> parts = Stream.of(Topics.AGG, Topics.EFFORT_AGG, Topics.TRACKS_AGG)
          .flatMap(t -> consumer.partitionsFor(t).stream())
          .map(pi -> new TopicPartition(pi.topic(), pi.partition())).toList();
      partitionCount = parts.size();
      consumer.assign(parts);
      consumer.seekToBeginning(parts);
      Map<TopicPartition, Long> end = consumer.endOffsets(parts);
      LOG.info("Replaying {} and {} ({} partitions)", Topics.AGG, Topics.EFFORT_AGG, parts.size());

      while (running) {
        for (ConsumerRecord<String, byte[]> r : consumer.poll(Duration.ofMillis(200))) {
          apply(r.topic(), r.key(), deser.deserialize(r.topic(), r.value()));
        }
        if (!caughtUp && parts.stream().allMatch(tp -> consumer.position(tp) >= end.get(tp))) {
          caughtUp = true;
          LOG.info("Caught up: {} cell/species keys, {} effort cells", cells.size(), effort.size());
        }
      }
    } catch (WakeupException e) {
      // shutting down
    } catch (RuntimeException e) {
      LOG.error("Aggregate view consumer died", e);
      running = false;
    } finally {
      consumer.close();
    }
  }

  void apply(String topic, String key, AggEvent event) {
    if (key == null) {
      return;
    }
    if (AggKey.isReset(key)) {
      if (event != null && event.type() == AggEvent.Type.RESET) {
        partitionResetIds.put(topic + ":" + event.partition(), event.resetId());
        resetSinceLastDrain.set(true);
      }
      return;
    }
    if (Topics.TRACKS_AGG.equals(topic)) {
      if (event == null) {
        tracks.remove(key);
      } else if (event.type() == AggEvent.Type.TRACK) {
        tracks.put(key, event.track());
      }
      dirtyTracks.add(key);
    } else if (Topics.EFFORT_AGG.equals(topic)) {
      if (event == null) {
        effort.remove(key);
      } else if (event.type() == AggEvent.Type.EFFORT) {
        effort.put(key, event.effort());
      }
      dirtyEffort.add(key);
    } else {
      if (event == null) {
        cells.remove(key);
      } else if (event.type() == AggEvent.Type.COUNT) {
        cells.put(key, event.count());
      }
      dirtyCells.add(key);
    }
    lastUpdateAtMs = System.currentTimeMillis();
  }

  // ------------------------------------------------------------- read side

  public boolean isHealthy() {
    return running;
  }

  public boolean caughtUp() {
    return caughtUp;
  }

  public Collection<CellCount> cells() {
    return cells.values();
  }

  public Collection<EffortCount> effort() {
    return effort.values();
  }

  public Collection<io.avian.common.model.Track> tracks() {
    return tracks.values();
  }

  public io.avian.common.model.Track track(String tagId) {
    return tracks.get(tagId);
  }

  /** Removes and returns the tag ids whose tracks changed since the last call. */
  public List<String> drainDirtyTracks() {
    return drain(dirtyTracks);
  }

  public CellCount cell(String key) {
    return cells.get(key);
  }

  public EffortCount effort(String cell) {
    return effort.get(cell);
  }

  public long lastUpdateAtMs() {
    return lastUpdateAtMs;
  }

  /** Latest reset requested (log order on the control topic), 0 if never reset. */
  public long currentResetId() {
    return control.currentResetId();
  }

  /** Species the current Clear retained (empty if it cleared everything or there was none). */
  public java.util.List<String> currentRetain() {
    var m = control.latest();
    return m == null ? java.util.List.of() : m.retainSpecies();
  }

  /** Number of aggregate partitions (sightings, effort, tracks) that have applied the current reset. */
  public int partitionsReset() {
    long current = currentResetId();
    return (int) partitionResetIds.values().stream().filter(id -> id == current).count();
  }

  public int partitionCount() {
    return partitionCount;
  }

  /** Removes and returns the cell/species keys changed since the last call. */
  public List<String> drainDirtyCells() {
    return drain(dirtyCells);
  }

  /** Removes and returns the effort cells changed since the last call. */
  public List<String> drainDirtyEffort() {
    return drain(dirtyEffort);
  }

  private static List<String> drain(Set<String> dirty) {
    List<String> out = new ArrayList<>();
    for (String k : dirty) {
      if (dirty.remove(k)) {
        out.add(k);
      }
    }
    return out;
  }

  public boolean drainResetFlag() {
    return resetSinceLastDrain.getAndSet(false);
  }
}
