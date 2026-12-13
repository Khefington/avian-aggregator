package io.avian.view.api;

import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

/**
 * {@code /api/scenario/*}: forwarded to the ingest service, which owns the producers, the inbox and
 * the reset generation. Browsers only ever talk to the view, through the one published port.
 */
@Path("/scenario")
@Produces(MediaType.APPLICATION_JSON)
public class ScenarioProxyResource {
  private final HttpClient http = HttpClient.newBuilder()
      .connectTimeout(Duration.ofSeconds(3)).proxy(HttpClient.Builder.NO_PROXY).build();
  private final String base;

  public ScenarioProxyResource(String ingestUrl) {
    this.base = ingestUrl.replaceAll("/+$", "") + "/api/scenario";
  }

  @GET
  public Response status() {
    return forward(HttpRequest.newBuilder(URI.create(base)).GET());
  }

  @GET
  @Path("expected")
  public Response expected() {
    return forward(HttpRequest.newBuilder(URI.create(base + "/expected")).GET());
  }

  @GET
  @Path("species")
  public Response species() {
    return forward(HttpRequest.newBuilder(URI.create(base + "/species")).GET());
  }

  @POST
  @Path("start")
  public Response start(String body) {
    return forward(HttpRequest.newBuilder(URI.create(base + "/start"))
        .header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(body == null ? "{}" : body)));
  }

  @POST
  @Path("stop")
  public Response stop() {
    return forward(HttpRequest.newBuilder(URI.create(base + "/stop"))
        .POST(HttpRequest.BodyPublishers.noBody()));
  }

  private Response forward(HttpRequest.Builder req) {
    try {
      HttpResponse<String> r = http.send(req.timeout(Duration.ofSeconds(10)).build(),
          HttpResponse.BodyHandlers.ofString());
      return Response.status(r.statusCode()).entity(r.body()).type(MediaType.APPLICATION_JSON)
          .build();
    } catch (IOException e) {
      return Response.status(502).type(MediaType.APPLICATION_JSON)
          .entity("{\"error\":\"ingest service unreachable: " + e.getClass().getSimpleName() + "\"}")
          .build();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return Response.status(503).build();
    }
  }
}
