package io.avian.aggregator;

import com.codahale.metrics.health.HealthCheck;
import io.dropwizard.configuration.EnvironmentVariableSubstitutor;
import io.dropwizard.configuration.SubstitutingSourceProvider;
import io.dropwizard.core.Application;
import io.dropwizard.core.setup.Bootstrap;
import io.dropwizard.core.setup.Environment;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.MediaType;
import java.net.InetAddress;
import java.util.Map;
import org.apache.kafka.streams.KafkaStreams;

/** Aggregator service: a Kafka Streams app wrapped in Dropwizard for health, metrics and status. */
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

  @Path("/status")
  @Produces(MediaType.APPLICATION_JSON)
  public static class StatusResource {
    private final StreamsService service;

    StatusResource(StreamsService service) {
      this.service = service;
    }

    @GET
    public Map<String, Object> status() throws Exception {
      return Map.of(
          "host", InetAddress.getLocalHost().getHostName(),
          "state", service.state().name(),
          "activePartitions", service.activePartitions(),
          "standbyPartitions", service.standbyPartitions(),
          "counted", SightingCountProcessor.COUNTED.get(),
          "checklistsCounted", EffortCountProcessor.COUNTED.get(),
          "fixesCounted", TrackProcessor.COUNTED.get(),
          "droppedPreReset", GenerationalCounter.DROPPED_PRE_RESET.get(),
          "retainedInFlight", GenerationalCounter.RETAINED_IN_FLIGHT.get());
    }
  }
}
