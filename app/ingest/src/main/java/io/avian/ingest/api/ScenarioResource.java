package io.avian.ingest.api;

import io.avian.ingest.scenario.ScenarioRunner;
import io.avian.ingest.scenario.ScenarioStatus;
import io.avian.ingest.scenario.StartRequest;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import java.util.Map;

/**
 * The scenario player's web API (/api/scenario): status, start and stop. The view passes these
 * calls on from the browser.
 */
@Path("/scenario")
@Produces(MediaType.APPLICATION_JSON)
public class ScenarioResource {
  private final ScenarioRunner runner;

  public ScenarioResource(ScenarioRunner runner) {
    this.runner = runner;
  }

  @GET
  public ScenarioStatusView status() {
    return new ScenarioStatusView(runner.status(), runner.inboxWaitingFiles(), runner.sentFixes());
  }

  @POST
  @Path("start")
  @Consumes(MediaType.APPLICATION_JSON)
  public Response start(StartRequest req) {
    try {
      return Response.ok(runner.startRun(
          req == null ? new StartRequest(null, null, null, null) : req)).build();
    } catch (IllegalStateException e) {
      return Response.status(409).entity(java.util.Map.of("error", e.getMessage())).build();
    } catch (IllegalArgumentException e) {
      return Response.status(400).entity(java.util.Map.of("error", e.getMessage())).build();
    }
  }

  /** The answer key: what the map must show once this run's reports are all counted. */
  @GET
  @Path("expected")
  public java.util.Map<String, Object> expected() {
    return runner.expected();
  }

  /** The species the simulation can produce, for choosing what an automatic Clear keeps. */
  @GET
  @Path("species")
  public java.util.List<String> species() {
    return io.avian.common.sim.SpeciesCatalog.SPECIES.stream()
        .map(sp -> io.avian.common.csv.SightingParser.normalizeSpecies(sp.name())).toList();
  }

  @POST
  @Path("stop")
  public ScenarioStatus stop() {
    return runner.stopRun("stopped by user");
  }
}
