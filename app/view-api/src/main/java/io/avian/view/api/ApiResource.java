package io.avian.view.api;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import io.avian.common.model.ResetMarker;
import io.avian.common.serde.JsonSerde;
import io.avian.view.ResetPublisher;
import io.avian.view.live.AggregateView;
import io.avian.view.live.LiveUpdates;
import io.avian.view.live.PipelineMeter;
import io.avian.view.payload.Snapshot;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.sse.Sse;
import jakarta.ws.rs.sse.SseEventSink;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The web API the page uses, under /api:
 *
 * - GET /api/snapshot: the whole current map (the tests use it too)
 * - GET /api/stream: a live stream: the whole map, then the changes as they happen
 * - GET /api/stats: totals, how far the latest Clear has got, and which instance of the view
 *   answered
 * - POST /api/reset: Clear the map (anyone may)
 */
@Path("/")
@Produces(MediaType.APPLICATION_JSON)
public class ApiResource {
  private final AggregateView view;
  private final LiveUpdates live;
  private final ResetPublisher resets;
  private final String instanceId;
  private final PipelineMeter meter;

  public ApiResource(AggregateView view, LiveUpdates live, ResetPublisher resets,
      PipelineMeter meter, String instanceId) {
    this.view = view;
    this.meter = meter;
    this.live = live;
    this.resets = resets;
    this.instanceId = instanceId;
  }

  @GET
  @Path("snapshot")
  public Snapshot snapshot() {
    return live.snapshot();
  }

  @GET
  @Path("stream")
  @Produces(MediaType.SERVER_SENT_EVENTS)
  public void stream(@Context SseEventSink sink, @Context Sse sse) {
    live.subscribe(sink, sse);
  }

  @GET
  @Path("stats")
  public Map<String, Object> stats() {
    Snapshot snap = live.snapshot();
    Map<String, Object> out = new LinkedHashMap<>();
    out.put("instanceId", instanceId);
    out.put("host", hostname());
    out.put("caughtUp", snap.caughtUp());
    out.put("totals", snap.totals());
    out.put("reset", snap.reset());
    out.put("resetComplete", snap.reset().complete());
    out.put("clients", live.clients());
    out.put("stream", live.streamStats());
    out.put("pipeline", meter.latest());
    out.put("lastUpdateAtMs", view.lastUpdateAtMs());
    return out;
  }

  /**
   * Clears the map for everyone. An optional body {"retainSpecies": ["American Robin"]} retains
   * those species as they are (totals, history, tracks, and their records still on the way); no
   * body or an empty list clears everything. Effort is always cleared.
   */
  @POST
  @Path("reset")
  @Consumes(MediaType.WILDCARD)
  public ResetMarker reset(String body) {
    List<String> retain = List.of();
    if (body != null && !body.isBlank()) {
      try {
        JsonNode node = JsonSerde.MAPPER.readTree(body).path("retainSpecies");
        if (!node.isMissingNode() && !node.isNull() && !node.isArray()) {
          throw new WebApplicationException("retainSpecies must be a list", 400);
        }
        List<String> out = new ArrayList<>();
        node.forEach(n -> out.add(n.asText()));
        retain = out;
      } catch (JsonProcessingException e) {
        throw new WebApplicationException("Body must be JSON: " + e.getOriginalMessage(), 400);
      }
    }
    ResetMarker clear = resets.reset(retain);
    view.published(clear);
    return clear;
  }

  private static String hostname() {
    try {
      return InetAddress.getLocalHost().getHostName();
    } catch (UnknownHostException e) {
      return "unknown";
    }
  }
}
