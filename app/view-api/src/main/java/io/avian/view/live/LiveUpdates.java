package io.avian.view.live;

import io.avian.common.model.CellCount;
import io.avian.common.model.EffortCount;
import io.avian.view.ViewConfiguration;
import io.avian.view.payload.Pipeline;
import io.avian.view.payload.ResetStatus;
import io.avian.view.payload.ResourceSummary;
import io.avian.view.payload.Snapshot;
import io.avian.view.payload.Totals;
import io.dropwizard.lifecycle.Managed;
import jakarta.ws.rs.sse.Sse;
import jakarta.ws.rs.sse.SseEventSink;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Pushes the shared map to every open browser over a live stream (Server-Sent Events). A new
 * browser first gets the whole map, then every interval the latest value of each key that changed.
 * Values are full totals, not additions, so a browser that misses or repeats one still ends up
 * right. After a Clear (or a very large change) everyone gets the whole map again.
 */
public final class LiveUpdates implements Managed {
  private static final Logger LOG = LoggerFactory.getLogger(LiveUpdates.class);

  private final ViewConfiguration cfg;
  private final AggregateView view;
  private final StreamClients clients = new StreamClients();
  private final DiffBuilder diffs;
  private final AtomicLong seq = new AtomicLong();
  private final Object lock = new Object();
  private ScheduledExecutorService exec;
  private ResetStatus lastSentReset;
  private volatile Pipeline pipeline;
  private volatile ResourceSummary resources;

  public LiveUpdates(ViewConfiguration cfg, AggregateView view) {
    this.cfg = cfg;
    this.view = view;
    this.diffs = new DiffBuilder(view);
  }

  @Override
  public void start() {
    exec = Executors.newSingleThreadScheduledExecutor(r -> new Thread(r, "live-updates"));
    exec.scheduleWithFixedDelay(this::tickSafely, cfg.getBroadcastIntervalMs(),
        cfg.getBroadcastIntervalMs(), TimeUnit.MILLISECONDS);
    exec.scheduleWithFixedDelay(clients::heartbeat, cfg.getHeartbeatSeconds(),
        cfg.getHeartbeatSeconds(), TimeUnit.SECONDS);
  }

  @Override
  public void stop() throws InterruptedException {
    if (exec != null) {
      exec.shutdownNow();
      exec.awaitTermination(5, TimeUnit.SECONDS);
    }
    clients.closeAll();
  }

  public int clients() {
    return clients.size();
  }

  public Map<String, Object> streamStats() {
    return clients.stats();
  }

  /**
   * From PipelineMeter, once a second: a small update, so the rate can drop to 0 when nothing is
   * happening.
   */
  public void publishPipeline(Pipeline p) {
    pipeline = p;
    synchronized (lock) {
      if (!clients.isEmpty()) {
        clients.broadcast("pipeline", p);
      }
    }
  }

  /** From ResourceView, every 2 seconds: CPU and memory for the top bar. */
  public void publishResources(ResourceSummary r) {
    resources = r;
    synchronized (lock) {
      if (!clients.isEmpty()) {
        clients.broadcast("resources", r);
      }
    }
  }

  ResetStatus resetStatus() {
    return new ResetStatus(view.currentResetId(), view.partitionsReset(),
        view.partitionCount(), view.currentRetain());
  }

  public Snapshot snapshot() {
    List<CellCount> cells = new ArrayList<>(view.cells());
    List<EffortCount> effort = new ArrayList<>(view.effort());
    return new Snapshot("snapshot", seq.get(), System.currentTimeMillis(),
        view.caughtUp(), resetStatus(), Totals.of(cells, effort), cells, effort,
        new ArrayList<>(view.layers().tracks()), new ArrayList<>(view.layers().zones()));
  }

  /**
   * Sends the whole map and adds the browser in one step, under the same lock the updates use, so
   * it can't miss or double an update.
   */
  public void subscribe(SseEventSink sink, Sse sse) {
    synchronized (lock) {
      clients.add(sink, sse, "snapshot", snapshot());
      Pipeline p = pipeline;
      if (p != null) {
        clients.send(sink, "pipeline", p);
      }
      ResourceSummary r = resources;
      if (r != null) {
        clients.send(sink, "resources", r);
      }
      clients.register(sink);
    }
  }

  private void tickSafely() {
    try {
      tick();
    } catch (RuntimeException e) {
      LOG.warn("Broadcast tick failed", e);
    }
  }

  private void tick() {
    synchronized (lock) {
      view.applyClears(); // hides out-of-date totals as soon as a Clear is committed
      boolean reset = view.drainResetFlag();
      List<String> changed = view.drainDirtyCells();
      List<String> changedEffort = view.drainDirtyEffort();
      List<String> changedTracks = view.layers().drainDirtyTracks();
      List<String> changedZones = view.layers().drainDirtyZones();
      ResetStatus status = resetStatus();
      boolean statusChanged = !status.equals(lastSentReset);
      if (changed.isEmpty() && changedEffort.isEmpty() && changedTracks.isEmpty()
          && changedZones.isEmpty() && !reset && !statusChanged) {
        return;
      }
      lastSentReset = status;
      if (clients.isEmpty()) {
        return;
      }
      seq.incrementAndGet();
      if (reset || changed.size() + changedEffort.size() > cfg.getMaxDiffSize()) {
        clients.broadcast("snapshot", snapshot());
        return;
      }
      clients.broadcast("diff",
          diffs.build(seq.get(), status, changed, changedEffort, changedTracks, changedZones));
    }
  }
}
