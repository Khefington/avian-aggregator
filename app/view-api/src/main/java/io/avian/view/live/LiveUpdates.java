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
 * Pushes the shared state to every connected browser over Server-Sent Events.
 *
 * <p>A new client first receives a full {@code snapshot}, then a {@code diff} every
 * {@code broadcastIntervalMs} containing the latest value of each key that changed. Diffs carry
 * absolute values, not increments, so a client that misses or repeats one still converges. After a
 * reset (or a very large change) everyone gets a fresh snapshot instead.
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

  /** From the PipelineMeter, once a second: a tiny event, so the rate can fall to 0 when idle. */
  public void publishPipeline(Pipeline p) {
    pipeline = p;
    synchronized (lock) {
      if (!clients.isEmpty()) {
        clients.broadcast("pipeline", p);
      }
    }
  }

  /** From the ResourceView, every two seconds: CPU and memory for the top bar. */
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

  /** Sends the snapshot and registers the sink under the same lock the tick uses: no gap, no race. */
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
