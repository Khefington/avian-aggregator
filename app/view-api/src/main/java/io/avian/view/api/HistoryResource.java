package io.avian.view.api;

import io.avian.view.history.HistoryStore;
import io.avian.view.live.AggregateView;
import io.avian.view.payload.HistoricalMap;
import io.avian.view.payload.Timeline;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.core.MediaType;
import java.sql.SQLException;

/**
 * The history API. GET /api/history/timeline (with from, to and points) gives the activity and
 * Clear markers for the slider. GET /api/history/map (with at) gives the map as it looked then.
 */
@Path("/history")
@Produces(MediaType.APPLICATION_JSON)
public class HistoryResource {
  private final HistoryStore store;
  private final AggregateView view;

  public HistoryResource(HistoryStore store, AggregateView view) {
    this.store = store;
    this.view = view;
  }

  @GET
  @Path("timeline")
  public Timeline timeline(@QueryParam("from") Long from, @QueryParam("to") Long to,
      @QueryParam("points") Integer points, @QueryParam("fit") Boolean fit) throws SQLException {
    long now = System.currentTimeMillis();
    long t = to == null ? now : Math.min(to, now);
    long f = from == null ? t - 3_600_000L : Math.max(from, now - store.retentionMs());
    return store.timeline(f, t, points == null ? 300 : Math.min(points, 2000),
        Boolean.TRUE.equals(fit));
  }

  @GET
  @Path("map")
  public HistoricalMap map(@QueryParam("at") Long at) throws SQLException {
    long now = System.currentTimeMillis();
    long t = at == null ? now : Math.max(Math.min(at, now), now - store.retentionMs());
    return store.mapAt(t, view.currentResetId());
  }
}
