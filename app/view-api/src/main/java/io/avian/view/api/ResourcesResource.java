package io.avian.view.api;

import io.avian.view.payload.ResourceSummary;
import io.avian.view.resources.ResourceView;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.MediaType;

/** {@code GET /api/resources}: CPU and memory of the app services and their machines. */
@Path("/resources")
@Produces(MediaType.APPLICATION_JSON)
public class ResourcesResource {
  private final ResourceView resources;

  public ResourcesResource(ResourceView resources) {
    this.resources = resources;
  }

  @GET
  public ResourceSummary resources() {
    return resources.summary(System.currentTimeMillis());
  }
}
