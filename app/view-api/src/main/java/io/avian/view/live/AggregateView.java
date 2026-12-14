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
import io.avian.common.model.ResetChain;
import io.avian.common.model.ResetMarker;
import io.avian.view.ViewConfiguration;
import io.dropwizard.lifecycle.Managed;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The live map (sightings per hexagon and species, effort per hexagon), kept in memory by every
 * instance of the view.
 *
 * Each aggregator only holds the totals for its own partitions. Instead of asking each aggregator,
 * every view reads all partitions of the aggregate topics (see AggregateConsumer), so every view
 * has the same map and a browser sees the same thing whichever copy answers.
 */
public final class AggregateView implements Managed {
  private static final Logger LOG = LoggerFactory.getLogger(AggregateView.class);

  private final ViewConfiguration cfg;
  private final StampedMap<CellCount> cells = new StampedMap<>(CellCount::species);
  private final StampedMap<EffortCount> effort = new StampedMap<>(e -> null);
  private final LiveLayers layers = new LiveLayers();
  private final Map<String, Long> partitionResetIds = new ConcurrentHashMap<>();
  private final AtomicBoolean resetSinceLastDrain = new AtomicBoolean();

  private AggregateConsumer consumer;
  private ControlFollower control;
  private volatile ViewClears clears = new ViewClears(ResetChain::empty, 0);
  private long shownGeneration; // the generation the totals were last filtered for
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
    clears = new ViewClears(control::chain, control.currentResetId());
    shownGeneration = control.currentResetId();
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
    synchronized (this) { // a Clear's purge must not run between the filter check and the store
      ClearFilter f = applyClears();
      if (!layers.apply(topic, key, event, f)) {
        StampedMap<?> target = Topics.EFFORT_AGG.equals(topic) ? effort : cells;
        if (event == null) {
          target.remove(key);
        } else if (event.type() == AggEventType.EFFORT) {
          effort.put(key, event.effort(), event.generation(), f);
        } else if (event.type() == AggEventType.COUNT) {
          cells.put(key, event.count(), event.generation(), f);
        }
      }
    }
    lastUpdateAtMs = System.currentTimeMillis();
  }

  /**
   * Brings the filter up to date with the committed Clears. When there is a new one, every total it
   * hides is removed at once and browsers are sent a fresh snapshot, so the map clears straight away
   * on every view, while the aggregator partitions catch up in the background. Called for every
   * record, on every broadcast tick, and when this view publishes a Clear.
   */
  synchronized ClearFilter applyClears() {
    ClearFilter f = clears.filter();
    if (f.current() != shownGeneration) {
      shownGeneration = f.current();
      int removed = cells.purge(f) + effort.purge(f) + layers.purge(f);
      resetSinceLastDrain.set(true);
      LOG.info("Clear {} applied to this view: {} totals hidden", f.current(), removed);
    }
    return f;
  }

  // What the page reads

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

  /** Tracks and zones. */
  public LiveLayers layers() {
    return layers;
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

  /** The latest Clear requested (in the order they were sent), 0 if never cleared. */
  public long currentResetId() {
    ResetMarker m = clears.latest();
    return m == null ? 0 : m.resetId();
  }

  /** Species the current Clear retained (empty if it cleared everything or there was none). */
  public List<String> currentRetain() {
    ResetMarker m = clears.latest();
    return m == null ? List.of() : m.retainSpecies();
  }

  /** Called as soon as this view publishes a clear, so its progress shows from the first moment. */
  public void published(ResetMarker clear) {
    clears.published(clear);
    applyClears();
  }


  /**
   * How many aggregate partitions (sightings, effort, tracks, zones) have finished applying the
   * current Clear.
   */
  public int partitionsReset() {
    long current = currentResetId();
    return (int) partitionResetIds.values().stream().filter(id -> id == current).count();
  }

  public int partitionCount() {
    return consumer == null ? 0 : consumer.partitionCount();
  }

  /** Removes and returns the hexagon/species keys changed since the last call. */
  public List<String> drainDirtyCells() {
    return cells.drainDirty();
  }

  /** Removes and returns the effort hexagons changed since the last call. */
  public List<String> drainDirtyEffort() {
    return effort.drainDirty();
  }

  public boolean drainResetFlag() {
    return resetSinceLastDrain.getAndSet(false);
  }
}
