package io.avian.aggregator;

import jakarta.ws.rs.GET;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.MediaType;
import java.net.InetAddress;
import java.util.Map;

/**
 * The aggregator's status page (GET /status): which partitions it is counting and how many records
 * it has counted, dropped or retained across a Clear.
 */
@Path("/status")
@Produces(MediaType.APPLICATION_JSON)
public class StatusResource {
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
        "zonesCounted", ZoneProcessor.COUNTED.get(),
        "droppedPreReset", AbstractGenerationalCounter.DROPPED_PRE_RESET.get(),
        "retainedInFlight", AbstractGenerationalCounter.RETAINED_IN_FLIGHT.get());
  }
}
