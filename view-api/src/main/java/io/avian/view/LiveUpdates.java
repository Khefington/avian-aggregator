package io.avian.view;

import com.fasterxml.jackson.core.JsonProcessingException;
import io.avian.common.model.CellCount;
import io.avian.common.model.EffortCount;
import io.avian.common.serde.JsonSerde;
import io.dropwizard.lifecycle.Managed;
import jakarta.ws.rs.sse.OutboundSseEvent;
import jakarta.ws.rs.sse.Sse;
import jakarta.ws.rs.sse.SseEventSink;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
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
  private final Set<SseEventSink> sinks = ConcurrentHashMap.newKeySet();
  private final AtomicLong seq = new AtomicLong();
  private final Object lock = new Object();
  private volatile Sse sse;
  private ScheduledExecutorService exec;
  private Payloads.ResetStatus lastSentReset;
  private volatile PipelineMeter.Pipeline pipeline;

  // Stream health, in /api/stats: a browser that keeps reconnecting shows up here with a reason.
  private final AtomicLong connects = new AtomicLong();
  private final AtomicLong drops = new AtomicLong();
  private volatile String lastDropReason;
  private volatile long lastDropAtMs;

  public LiveUpdates(ViewConfiguration cfg, AggregateView view) {
    this.cfg = cfg;
    this.view = view;
  }

  @Override
  public void start() {
    exec = Executors.newSingleThreadScheduledExecutor(r -> new Thread(r, "live-updates"));
    exec.scheduleWithFixedDelay(this::tickSafely, cfg.getBroadcastIntervalMs(),
        cfg.getBroadcastIntervalMs(), TimeUnit.MILLISECONDS);
    exec.scheduleWithFixedDelay(this::heartbeat, cfg.getHeartbeatSeconds(),
        cfg.getHeartbeatSeconds(), TimeUnit.SECONDS);
  }

  @Override
  public void stop() throws InterruptedException {
    if (exec != null) {
      exec.shutdownNow();
      exec.awaitTermination(5, TimeUnit.SECONDS);
    }
    sinks.forEach(SseEventSink::close);
  }

  public int clients() {
    return sinks.size();
  }

  public java.util.Map<String, Object> streamStats() {
    java.util.Map<String, Object> m = new java.util.LinkedHashMap<>();
    m.put("clients", sinks.size());
    m.put("connects", connects.get());
    m.put("drops", drops.get());
    m.put("lastDropReason", lastDropReason);
    m.put("lastDropAtMs", lastDropAtMs == 0 ? null : lastDropAtMs);
    return m;
  }

  /** From the PipelineMeter, once a second: a tiny event, so the rate can fall to 0 when idle. */
  public void publishPipeline(PipelineMeter.Pipeline p) {
    pipeline = p;
    synchronized (lock) {
      if (!sinks.isEmpty()) {
        sinks.forEach(s -> send(s, "pipeline", p));
      }
    }
  }

  Payloads.ResetStatus resetStatus() {
    return new Payloads.ResetStatus(view.currentResetId(), view.partitionsReset(),
        view.partitionCount(), view.currentRetain());
  }

  public Payloads.Snapshot snapshot() {
    List<CellCount> cells = new ArrayList<>(view.cells());
    List<EffortCount> effort = new ArrayList<>(view.effort());
    return new Payloads.Snapshot("snapshot", seq.get(), System.currentTimeMillis(),
        view.caughtUp(), resetStatus(), Payloads.Totals.of(cells, effort), cells, effort,
        new ArrayList<>(view.tracks()));
  }

  /** Sends the snapshot and registers the sink under the same lock the tick uses: no gap, no race. */
  public void subscribe(SseEventSink sink, Sse sse) {
    this.sse = sse;
    connects.incrementAndGet();
    synchronized (lock) {
      // reconnectDelay sets the SSE "retry:" field: after a drop, browsers wait 2 s, not ~3 s
      // of browser default, and never hammer the server.
      sendEvent(sink, sse.newEventBuilder().name("snapshot").reconnectDelay(2000)
          .data(json(snapshot())).build());
      PipelineMeter.Pipeline p = pipeline;
      if (p != null) {
        send(sink, "pipeline", p);
      }
      sinks.add(sink);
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
      List<String> changedTracks = view.drainDirtyTracks();
      Payloads.ResetStatus status = resetStatus();
      boolean statusChanged = !status.equals(lastSentReset);
      if (changed.isEmpty() && changedEffort.isEmpty() && changedTracks.isEmpty() && !reset
          && !statusChanged) {
        return;
      }
      lastSentReset = status;
      if (sinks.isEmpty()) {
        return;
      }
      seq.incrementAndGet();
      if (reset || changed.size() + changedEffort.size() > cfg.getMaxDiffSize()) {
        Payloads.Snapshot snap = snapshot();
        sinks.forEach(s -> send(s, "snapshot", snap));
        return;
      }
      List<CellCount> upserts = new ArrayList<>();
      List<String> deletes = new ArrayList<>();
      for (String k : changed) {
        CellCount c = view.cell(k);
        if (c == null) {
          deletes.add(k);
        } else {
          upserts.add(c);
        }
      }
      List<EffortCount> effortUpserts = new ArrayList<>();
      List<String> effortDeletes = new ArrayList<>();
      for (String k : changedEffort) {
        EffortCount e = view.effort(k);
        if (e == null) {
          effortDeletes.add(k);
        } else {
          effortUpserts.add(e);
        }
      }
      List<io.avian.common.model.Track> trackUpserts = new ArrayList<>();
      List<String> trackDeletes = new ArrayList<>();
      for (String k : changedTracks) {
        var t = view.track(k);
        if (t == null) {
          trackDeletes.add(k);
        } else {
          trackUpserts.add(t);
        }
      }
      Payloads.Diff diff = new Payloads.Diff("diff", seq.get(), System.currentTimeMillis(),
          status, Payloads.Totals.of(view.cells(), view.effort()), upserts, deletes,
          effortUpserts, effortDeletes, trackUpserts, trackDeletes);
      sinks.forEach(s -> send(s, "diff", diff));
    }
  }

  private void heartbeat() {
    Sse s = sse;
    if (s == null) {
      return;
    }
    OutboundSseEvent ping = s.newEventBuilder().comment("ping").build();
    for (SseEventSink sink : sinks) {
      sendEvent(sink, ping);
    }
  }

  private void send(SseEventSink sink, String name, Object payload) {
    sendEvent(sink, sse.newEventBuilder().name(name).data(json(payload)).build());
  }

  private static String json(Object payload) {
    try {
      return JsonSerde.MAPPER.writeValueAsString(payload);
    } catch (JsonProcessingException e) {
      throw new IllegalStateException(e);
    }
  }

  private void sendEvent(SseEventSink sink, OutboundSseEvent event) {
    if (sink.isClosed()) {
      dropped(sink, "closed by client");
      return;
    }
    sink.send(event).exceptionally(err -> {
      Throwable root = err;
      while (root.getCause() != null && root.getCause() != root) {
        root = root.getCause();
      }
      dropped(sink, root.getClass().getSimpleName()
          + (root.getMessage() == null ? "" : ": " + root.getMessage()));
      try {
        sink.close();
      } catch (RuntimeException ignored) {
        // already closed
      }
      return null;
    });
  }

  private void dropped(SseEventSink sink, String reason) {
    if (sinks.remove(sink)) { // count each client once
      drops.incrementAndGet();
      lastDropAtMs = System.currentTimeMillis();
      lastDropReason = reason;
      LOG.info("Live stream client dropped ({} still open): {}", sinks.size(), reason);
    }
  }
}
