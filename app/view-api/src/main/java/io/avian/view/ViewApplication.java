package io.avian.view;

import com.codahale.metrics.health.HealthCheck;
import io.avian.common.metrics.ResourceReporter;
import io.avian.view.api.ApiResource;
import io.avian.view.api.HistoryResource;
import io.avian.view.api.ResourcesResource;
import io.avian.view.api.ScenarioProxyResource;
import io.avian.view.api.ZonesResource;
import io.avian.view.history.HistoryStore;
import io.avian.view.live.AggregateView;
import io.avian.view.live.LiveUpdates;
import io.avian.view.live.PipelineMeter;
import io.avian.view.resources.ResourceView;
import io.dropwizard.assets.AssetsBundle;
import io.dropwizard.configuration.EnvironmentVariableSubstitutor;
import io.dropwizard.configuration.SubstitutingSourceProvider;
import io.dropwizard.core.Application;
import io.dropwizard.core.setup.Bootstrap;
import io.dropwizard.core.setup.Environment;
import io.dropwizard.lifecycle.Managed;
import org.glassfish.jersey.media.sse.SseFeature;

/** View service: shared state for every browser, the reset endpoint, and the bundled React UI. */
public class ViewApplication extends Application<ViewConfiguration> {

  public static void main(String[] args) throws Exception {
    new ViewApplication().run(args);
  }

  @Override
  public String getName() {
    return "avian-view";
  }

  @Override
  public void initialize(Bootstrap<ViewConfiguration> bootstrap) {
    bootstrap.setConfigurationSourceProvider(new SubstitutingSourceProvider(
        bootstrap.getConfigurationSourceProvider(), new EnvironmentVariableSubstitutor(false)));
    // The React build comes from the avian-ui module's jar (classpath /ui).
    bootstrap.addBundle(new AssetsBundle("/ui", "/", "index.html", "ui"));
  }

  @Override
  public void run(ViewConfiguration cfg, Environment env) {
    AggregateView view = new AggregateView(cfg);
    ResetPublisher resets = new ResetPublisher(cfg);
    LiveUpdates live = new LiveUpdates(cfg, view);
    HistoryStore history = new HistoryStore(cfg);
    PipelineMeter meter = new PipelineMeter(cfg, view, live::publishPipeline);
    // Start order matters: the view creates topics before the reset producer and history need them.
    env.lifecycle().manage(view);
    env.lifecycle().manage(resets);
    env.lifecycle().manage(live);
    env.lifecycle().manage(history);
    env.lifecycle().manage(meter);
    ResourceView resourceView = new ResourceView(cfg, live::publishResources);
    env.lifecycle().manage(resourceView);
    ResourceReporter reporter = new ResourceReporter(cfg.getKafka(), "view", cfg.getInstanceId());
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

    env.jersey().register(new ZonesResource(view));
    env.jersey().register(new ResourcesResource(resourceView));
    env.jersey().register(SseFeature.class);
    env.jersey().register(new ApiResource(view, live, resets, meter, cfg.getInstanceId()));
    env.jersey().register(new HistoryResource(history, view));
    env.jersey().register(new ScenarioProxyResource(cfg.getIngestUrl()));

    env.healthChecks().register("aggregate-view", new HealthCheck() {
      @Override
      protected Result check() {
        if (!view.isHealthy()) {
          return Result.unhealthy("consumer stopped");
        }
        if (!history.isHealthy()) {
          return Result.unhealthy("history consumer stopped");
        }
        return Result.healthy(view.caughtUp() ? "caught up" : "replaying");
      }
    });
  }
}
