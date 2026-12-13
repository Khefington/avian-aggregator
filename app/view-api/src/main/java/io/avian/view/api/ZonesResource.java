package io.avian.view.api;

import jakarta.ws.rs.GET;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.Response;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;

/**
 * {@code GET /api/zones}: the zones drawn on the globe (flyways, avian-flu control zones, nesting
 * sanctuaries), as GeoJSON. A file at {@code ZONES_FILE} replaces the built-in set; it is re-read
 * on every request, so edits show up on the next page load without a restart.
 */
@Path("/zones")
@Produces("application/geo+json")
public class ZonesResource {
  private final String file;

  public ZonesResource(String file) {
    this.file = file;
  }

  @GET
  public Response zones() throws IOException {
    if (file != null && !file.isBlank()) {
      java.nio.file.Path p = java.nio.file.Path.of(file);
      if (Files.isRegularFile(p)) {
        return Response.ok(Files.readString(p, StandardCharsets.UTF_8))
            .header("Cache-Control", "no-cache").build();
      }
    }
    try (InputStream in = ZonesResource.class.getResourceAsStream("/zones.geojson")) {
      if (in == null) {
        return Response.status(404).build();
      }
      return Response.ok(new String(in.readAllBytes(), StandardCharsets.UTF_8))
          .header("Cache-Control", "no-cache").build();
    }
  }
}
