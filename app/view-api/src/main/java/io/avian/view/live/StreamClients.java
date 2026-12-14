package io.avian.view.live;

import com.fasterxml.jackson.core.JsonProcessingException;
import io.avian.common.serde.JsonSerde;
import jakarta.ws.rs.sse.OutboundSseEvent;
import jakarta.ws.rs.sse.Sse;
import jakarta.ws.rs.sse.SseEventSink;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The browsers connected to /api/stream: sends them updates, keeps the connection alive with pings,
 * and counts dropped connections. A browser whose send fails is closed and removed once.
 */
final class StreamClients {
  private static final Logger LOG = LoggerFactory.getLogger(LiveUpdates.class);

  private final Set<SseEventSink> sinks = ConcurrentHashMap.newKeySet();
  private volatile Sse sse;
  // Stream health, shown in /api/stats: a browser that keeps reconnecting shows up here with a
  // reason.
  private final AtomicLong connects = new AtomicLong();
  private final AtomicLong drops = new AtomicLong();
  private volatile String lastDropReason;
  private volatile long lastDropAtMs;

  /** Sends the first update (with the reconnect delay) and starts sending to the browser. */
  void add(SseEventSink sink, Sse sse, String firstEventName, Object firstPayload) {
    this.sse = sse;
    connects.incrementAndGet();
    // Tells browsers to wait 2 seconds before reconnecting after a drop, instead of their default
    // of about 3, so they never flood the server.
    sendEvent(sink, sse.newEventBuilder().name(firstEventName).reconnectDelay(2000)
        .data(json(firstPayload)).build());
  }

  void register(SseEventSink sink) {
    sinks.add(sink);
  }

  boolean isEmpty() {
    return sinks.isEmpty();
  }

  int size() {
    return sinks.size();
  }

  Map<String, Object> stats() {
    Map<String, Object> m = new LinkedHashMap<>();
    m.put("clients", sinks.size());
    m.put("connects", connects.get());
    m.put("drops", drops.get());
    m.put("lastDropReason", lastDropReason);
    m.put("lastDropAtMs", lastDropAtMs == 0 ? null : lastDropAtMs);
    return m;
  }

  void broadcast(String name, Object payload) {
    sinks.forEach(s -> send(s, name, payload));
  }

  void send(SseEventSink sink, String name, Object payload) {
    sendEvent(sink, sse.newEventBuilder().name(name).data(json(payload)).build());
  }

  /**
   * Sends an empty "ping" line to every browser, so nothing in between closes an idle connection.
   */
  void heartbeat() {
    Sse s = sse;
    if (s == null) {
      return;
    }
    OutboundSseEvent ping = s.newEventBuilder().comment("ping").build();
    for (SseEventSink sink : sinks) {
      sendEvent(sink, ping);
    }
  }

  void closeAll() {
    sinks.forEach(SseEventSink::close);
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
    if (sinks.remove(sink)) { // count each browser once
      drops.incrementAndGet();
      lastDropAtMs = System.currentTimeMillis();
      lastDropReason = reason;
      LOG.info("Live stream client dropped ({} still open): {}", sinks.size(), reason);
    }
  }
}
