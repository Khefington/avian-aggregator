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

/**
 * The ingest service: reads the files dropped into the inbox folder and sends their records to
 * Kafka, and runs the scenario player.
 */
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
    // Values like ${VAR:-default} in the YAML file are filled in from environment variables, so one
    // image works everywhere.
    bootstrap.setConfigurationSourceProvider(new SubstitutingSourceProvider(
        bootstrap.getConfigurationSourceProvider(), new EnvironmentVariableSubstitutor(false)));
  }

  @Override
  public void run(IngestConfiguration cfg, Environment env) {
    IngestStats stats = new IngestStats();
    FileIngester ingester = new FileIngester(cfg, stats);
    env.lifecycle().manage(ingester);
    ScenarioRunner scenarios = new ScenarioRunner(cfg, ingester, stats::linesHandled);
    env.lifecycle().manage(scenarios);
    ResourceReporter reporter = new ResourceReporter(cfg.getKafka(), "ingest", cfg.getInstanceId());
    // start reporting only after the services above have created the topics
    env.lifecycle().manage(new Managed() {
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
