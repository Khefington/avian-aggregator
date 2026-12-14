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
    return Map.ofEntries(
        Map.entry("host", InetAddress.getLocalHost().getHostName()),
        Map.entry("state", service.state().name()),
        Map.entry("activePartitions", service.activePartitions()),
        Map.entry("standbyPartitions", service.standbyPartitions()),
        Map.entry("counted", SightingCountProcessor.COUNTED.get()),
        Map.entry("checklistsCounted", EffortCountProcessor.COUNTED.get()),
        Map.entry("fixesCounted", TrackProcessor.COUNTED.get()),
        Map.entry("zonesCounted", ZoneProcessor.COUNTED.get()),
        Map.entry("droppedPreReset", AbstractGenerationalCounter.DROPPED_PRE_RESET.get()),
        Map.entry("retainedInFlight", AbstractGenerationalCounter.RETAINED_IN_FLIGHT.get()),
        Map.entry("skippedAheadOfClear", ClearsAhead.SKIPPED.get()));
  }
}
