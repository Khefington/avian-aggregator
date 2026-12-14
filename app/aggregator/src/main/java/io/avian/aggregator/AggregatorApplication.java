package io.avian.aggregator;

import com.codahale.metrics.health.HealthCheck;
import io.avian.common.metrics.ResourceReporter;
import io.dropwizard.configuration.EnvironmentVariableSubstitutor;
import io.dropwizard.configuration.SubstitutingSourceProvider;
import io.dropwizard.core.Application;
import io.dropwizard.core.setup.Bootstrap;
import io.dropwizard.core.setup.Environment;
import io.dropwizard.lifecycle.Managed;
import org.apache.kafka.streams.KafkaStreams;

/**
 * The aggregator service: the program that does the counting. It runs the Kafka Streams counting
 * engine inside Dropwizard, which adds a health check, metrics and a small status page.
 */
public class AggregatorApplication extends Application<AggregatorConfiguration> {

  public static void main(String[] args) throws Exception {
    new AggregatorApplication().run(args);
  }

  @Override
  public String getName() {
    return "avian-aggregator";
  }

  @Override
  public void initialize(Bootstrap<AggregatorConfiguration> bootstrap) {
    bootstrap.setConfigurationSourceProvider(new SubstitutingSourceProvider(
        bootstrap.getConfigurationSourceProvider(), new EnvironmentVariableSubstitutor(false)));
  }

  @Override
  public void run(AggregatorConfiguration cfg, Environment env) {
    StreamsService service = new StreamsService(cfg);
    env.lifecycle().manage(service);
    ResourceReporter reporter = new ResourceReporter(cfg.getKafka(), "aggregator", System.getenv("INSTANCE_ID"));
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

    env.healthChecks().register("streams", new HealthCheck() {
      @Override
      protected Result check() {
        KafkaStreams.State s = service.state();
        return s.isRunningOrRebalancing() || s == KafkaStreams.State.CREATED
            ? Result.healthy(s.name()) : Result.unhealthy(s.name());
      }
    });
    env.jersey().register(new StatusResource(service));
  }

}
