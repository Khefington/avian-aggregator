package io.avian.view.live;

import io.avian.common.ControlFollower;
import io.avian.common.KafkaSettings;
import io.avian.common.TopicBootstrap;
import io.avian.common.Topics;
import io.avian.common.model.AggEvent;
import io.avian.common.model.AggEventType;
import io.avian.common.model.AggKey;
import io.avian.common.model.CellCount;
import io.avian.common.model.EffortCount;
import io.avian.common.model.Track;
import io.avian.view.ViewConfiguration;
import io.dropwizard.lifecycle.Managed;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * The live map (sightings per cell and species, effort per cell), held in memory by every view
 * replica.
 *
 * <p>Each aggregator replica only holds counts for its own partitions. Rather than querying every
 * replica, each view replica reads <em>all</em> partitions of the compacted aggregate topics
 * ({@link AggregateConsumer}), so every replica converges on identical state and a browser gets the
 * same map whichever replica answers.
 */
public final class AggregateView implements Managed {

  private final ViewConfiguration cfg;
  private final Map<String, CellCount> cells = new ConcurrentHashMap<>();
  private final Map<String, EffortCount> effort = new ConcurrentHashMap<>();
  private final DirtyKeys dirtyCells = new DirtyKeys();
  private final DirtyKeys dirtyEffort = new DirtyKeys();
  private final Map<String, Track> tracks = new ConcurrentHashMap<>();
  private final DirtyKeys dirtyTracks = new DirtyKeys();
  private final Map<String, Long> partitionResetIds = new ConcurrentHashMap<>();
  private final AtomicBoolean resetSinceLastDrain = new AtomicBoolean();

  private AggregateConsumer consumer;
  private ControlFollower control;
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
    consumer = new AggregateConsumer(kafka, cfg.getInstanceId(), this);
    consumer.start();
  }

  @Override
  public void stop() {
    if (consumer != null) {
      consumer.stop();
    }
    if (control != null) {
      control.close();
    }
  }

  void apply(String topic, String key, AggEvent event) {
    if (key == null) {
      return;
    }
    if (AggKey.isReset(key)) {
      if (event != null && event.type() == AggEventType.RESET) {
        partitionResetIds.put(topic + ":" + event.partition(), event.resetId());
        resetSinceLastDrain.set(true);
      }
      return;
    }
    if (Topics.TRACKS_AGG.equals(topic)) {
      if (event == null) {
        tracks.remove(key);
      } else if (event.type() == AggEventType.TRACK) {
        tracks.put(key, event.track());
      }
      dirtyTracks.add(key);
    } else if (Topics.EFFORT_AGG.equals(topic)) {
      if (event == null) {
        effort.remove(key);
      } else if (event.type() == AggEventType.EFFORT) {
        effort.put(key, event.effort());
      }
      dirtyEffort.add(key);
    } else {
      if (event == null) {
        cells.remove(key);
      } else if (event.type() == AggEventType.COUNT) {
        cells.put(key, event.count());
      }
      dirtyCells.add(key);
    }
    lastUpdateAtMs = System.currentTimeMillis();
  }

  // ------------------------------------------------------------- read side

  public boolean isHealthy() {
    return consumer != null && consumer.running();
  }

  public boolean caughtUp() {
    return consumer != null && consumer.caughtUp();
  }

  public Collection<CellCount> cells() {
    return cells.values();
  }

  public Collection<EffortCount> effort() {
    return effort.values();
  }

  public Collection<Track> tracks() {
    return tracks.values();
  }

  public Track track(String tagId) {
    return tracks.get(tagId);
  }

  /** Removes and returns the tag ids whose tracks changed since the last call. */
  public List<String> drainDirtyTracks() {
    return dirtyTracks.drain();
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
  public List<String> currentRetain() {
    var m = control.latest();
    return m == null ? List.of() : m.retainSpecies();
  }

  /** Number of aggregate partitions (sightings, effort, tracks) that have applied the current reset. */
  public int partitionsReset() {
    long current = currentResetId();
    return (int) partitionResetIds.values().stream().filter(id -> id == current).count();
  }

  public int partitionCount() {
    return consumer == null ? 0 : consumer.partitionCount();
  }

  /** Removes and returns the cell/species keys changed since the last call. */
  public List<String> drainDirtyCells() {
    return dirtyCells.drain();
  }

  /** Removes and returns the effort cells changed since the last call. */
  public List<String> drainDirtyEffort() {
    return dirtyEffort.drain();
  }

  public boolean drainResetFlag() {
    return resetSinceLastDrain.getAndSet(false);
  }
}
