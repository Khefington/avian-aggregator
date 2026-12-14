package io.avian.view;

import io.avian.common.model.ResetMarker;
import io.dropwizard.lifecycle.Managed;
import java.util.List;

/** Sends a Clear when someone presses the Clear button; starts and stops with the view service. */
public final class ResetPublisher implements Managed {
  private final ViewConfiguration cfg;
  private io.avian.common.ResetPublisher publisher;

  public ResetPublisher(ViewConfiguration cfg) {
    this.cfg = cfg;
  }

  @Override
  public void start() {
    publisher = new io.avian.common.ResetPublisher(cfg.getKafka(), "view-" + cfg.getInstanceId());
  }

  @Override
  public void stop() {
    if (publisher != null) {
      publisher.close();
    }
  }

  public ResetMarker reset() {
    return reset(List.of());
  }

  public ResetMarker reset(List<String> retainSpecies) {
    return publisher.reset(retainSpecies);
  }
}
