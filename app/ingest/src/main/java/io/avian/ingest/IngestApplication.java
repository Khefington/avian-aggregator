package io.avian.ingest;

import com.codahale.metrics.health.HealthCheck;
import io.avian.common.metrics.ResourceReporter;
import io.avian.ingest.api.ScenarioResource;
import io.avian.ingest.api.StatusResource;
import io.avian.ingest.inbox.FileIngester;
import io.avian.ingest.inbox.IngestStats;
import io.avian.ingest.scenario.ScenarioRunner;
import io.dropwizard.configuration.EnvironmentVariableSubstitutor;
import io.dropwizard.configuration.SubstitutingSourceProvider;
import io.dropwizard.core.Application;
import io.dropwizard.core.setup.Bootstrap;
import io.dropwizard.core.setup.Environment;
import io.dropwizard.lifecycle.Managed;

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
    ResourceReporter reporter = new ResourceReporter(cfg.getKafka(), "ingest", cfg.getInstanceId());
    env.lifecycle().manage(new Managed() { // after the services above have created the topics
      @Override
      public void start() {
        reporter.start();
      }

      @Override
      public void stop() {
        reporter.close();
      }
    });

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

}
