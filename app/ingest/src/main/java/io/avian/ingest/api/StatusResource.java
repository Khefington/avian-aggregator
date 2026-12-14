package io.avian.ingest.api;

import io.avian.ingest.IngestConfiguration;
import io.avian.ingest.inbox.FileIngester;
import io.avian.ingest.inbox.IngestStats;
import io.avian.ingest.inbox.SourceConfig;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.MediaType;
import java.util.Map;

/**
 * The ingest service's status page (/api/status): its watched folders, the last Clear it handled,
 * and its counters.
 */
@Path("/status")
@Produces(MediaType.APPLICATION_JSON)
public class StatusResource {
  private final IngestConfiguration cfg;
  private final IngestStats stats;
  private final FileIngester ingester;

  public StatusResource(IngestConfiguration cfg, IngestStats stats, FileIngester ingester) {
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
