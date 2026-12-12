package io.avian.ingest;

import com.codahale.metrics.health.HealthCheck;
import io.dropwizard.configuration.EnvironmentVariableSubstitutor;
import io.dropwizard.configuration.SubstitutingSourceProvider;
import io.dropwizard.core.Application;
import io.dropwizard.core.setup.Bootstrap;
import io.dropwizard.core.setup.Environment;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import java.util.Map;

/** Ingest service: inbox directory to {@code avian.sightings.raw}. */
public class IngestApplication extends Application<IngestConfiguration> {

  public static void main(String[] args) throws Exception {
    new IngestApplication().run(args);
  }

  @Override
  public String getName() {
    return "avian-ingest";
  }

  @Override
  public void initialize(Bootstrap<IngestConfiguration> bootstrap) {
    // ${VAR:-default} in YAML is filled from the environment, so one image works in every stack.
    bootstrap.setConfigurationSourceProvider(new SubstitutingSourceProvider(
        bootstrap.getConfigurationSourceProvider(), new EnvironmentVariableSubstitutor(false)));
  }

  @Override
  public void run(IngestConfiguration cfg, Environment env) {
    IngestStats stats = new IngestStats();
    FileIngester ingester = new FileIngester(cfg, stats);
    env.lifecycle().manage(ingester);
    ScenarioRunner scenarios = new ScenarioRunner(cfg, ingester);
    env.lifecycle().manage(scenarios);

    env.healthChecks().register("ingester", new HealthCheck() {
      @Override
      protected Result check() {
        return ingester.isHealthy() ? Result.healthy() : Result.unhealthy(
            String.valueOf(stats.lastError()));
      }
    });
    io.avian.common.SchemaContracts.registerInBackground(cfg.getKafka());
    env.jersey().register(new StatusResource(cfg, stats, ingester));
    env.jersey().register(new ScenarioResource(scenarios));
  }

  @Path("/status")
  @Produces(MediaType.APPLICATION_JSON)
  public static class StatusResource {
    private final IngestConfiguration cfg;
    private final IngestStats stats;
    private final FileIngester ingester;

    StatusResource(IngestConfiguration cfg, IngestStats stats, FileIngester ingester) {
      this.cfg = cfg;
      this.stats = stats;
      this.ingester = ingester;
    }

    @GET
    public Map<String, Object> status() {
      return Map.of(
          "instanceId", cfg.getInstanceId(),
          "inboxRoot", cfg.getInboxRoot(),
          "sources", cfg.getSources().stream().map(SourceConfig::getSubdirectory).toList(),
          "handledResetId", ingester.handledResetId(),
          "stats", stats);
    }
  }

  /** {@code /api/scenario}: status, start, stop. The view proxies this for the browser. */
  @Path("/scenario")
  @Produces(MediaType.APPLICATION_JSON)
  public static class ScenarioResource {
    private final ScenarioRunner runner;

    ScenarioResource(ScenarioRunner runner) {
      this.runner = runner;
    }

    /** The run status plus what is still waiting in the inbox (FILES mode's part of the backlog). */
    public record StatusView(@com.fasterxml.jackson.annotation.JsonUnwrapped ScenarioRunner.Status run,
        int inboxWaitingFiles, long sentFixes) {}

    @GET
    public StatusView status() {
      return new StatusView(runner.status(), runner.inboxWaitingFiles(), runner.sentFixes());
    }

    @POST
    @Path("start")
    @Consumes(MediaType.APPLICATION_JSON)
    public Response start(ScenarioRunner.StartRequest req) {
      try {
        return Response.ok(runner.startRun(
            req == null ? new ScenarioRunner.StartRequest(null, null, null, null) : req)).build();
      } catch (IllegalStateException e) {
        return Response.status(409).entity(java.util.Map.of("error", e.getMessage())).build();
      } catch (IllegalArgumentException e) {
        return Response.status(400).entity(java.util.Map.of("error", e.getMessage())).build();
      }
    }

    /** The oracle: what the map must show once this run's data is processed (see the runner). */
    @GET
    @Path("expected")
    public java.util.Map<String, Object> expected() {
      return runner.expected();
    }

    /** Species the simulation can produce, for choosing what an auto-reset keeps. */
    @GET
    @Path("species")
    public java.util.List<String> species() {
      return io.avian.common.sim.ScenarioModel.SPECIES.stream()
          .map(sp -> io.avian.common.csv.SightingParser.normalizeSpecies(sp.name())).toList();
    }

    @POST
    @Path("stop")
    public ScenarioRunner.Status stop() {
      return runner.stopRun("stopped by user");
    }
  }
}
