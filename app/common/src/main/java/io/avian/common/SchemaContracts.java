package io.avian.common;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.avian.common.serde.JsonSerde;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The message contract: one JSON Schema per topic value, registered in Confluent Schema Registry
 * under the usual {@code <topic>-value} subject with BACKWARD compatibility, so a change that would
 * break existing readers is refused by the registry.
 *
 * <p>Records stay plain JSON on the wire (no Confluent framing), so every consumer, Kafka's CLI and
 * the Kafbat UI read them as-is. The schemas are checked against real serialized records in
 * {@code SchemaContractsTest}.
 */
public final class SchemaContracts {
  private static final Logger LOG = LoggerFactory.getLogger(SchemaContracts.class);

  /** Topic -> schema resource under /schemas. */
  public static final Map<String, String> BY_TOPIC = new LinkedHashMap<>();

  static {
    BY_TOPIC.put(Topics.RAW, "raw-event");
    BY_TOPIC.put(Topics.EFFORT_RAW, "raw-event");
    BY_TOPIC.put(Topics.TRACKS_RAW, "raw-event");
    BY_TOPIC.put(Topics.ZONES_RAW, "raw-event");
    BY_TOPIC.put(Topics.AGG, "agg-event");
    BY_TOPIC.put(Topics.EFFORT_AGG, "agg-event");
    BY_TOPIC.put(Topics.TRACKS_AGG, "agg-event");
    BY_TOPIC.put(Topics.ZONES_AGG, "agg-event");
    BY_TOPIC.put(Topics.METRICS, "resource-sample");
    BY_TOPIC.put(Topics.HISTORY, "history-event");
    BY_TOPIC.put(Topics.INGEST_LEDGER, "ledger-entry");
    BY_TOPIC.put(Topics.CONTROL, "reset-marker");
  }

  private SchemaContracts() {}

  public static String schema(String name) {
    try (InputStream in = SchemaContracts.class.getResourceAsStream("/schemas/" + name
        + ".schema.json")) {
      if (in == null) {
        throw new IllegalStateException("missing schema " + name);
      }
      return new String(in.readAllBytes(), StandardCharsets.UTF_8);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** Registers every subject, retrying in the background until the registry answers. */
  public static void registerInBackground(KafkaSettings settings) {
    String url = settings.getSchemaRegistryUrl();
    if (url == null || url.isBlank()) {
      return;
    }
    Thread t = new Thread(() -> {
      long deadline = System.currentTimeMillis() + Duration.ofMinutes(10).toMillis();
      long backoff = 2000;
      while (System.currentTimeMillis() < deadline) {
        try {
          register(url);
          return;
        } catch (IOException | RuntimeException e) {
          LOG.info("Schema Registry at {} not ready ({}); retrying", url, e.toString());
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          return;
        }
        try {
          Thread.sleep(backoff);
        } catch (InterruptedException e) {
          return;
        }
        backoff = Math.min(backoff * 2, 30_000);
      }
      LOG.warn("Gave up registering schemas at {}", url);
    }, "schema-registration");
    t.setDaemon(true);
    t.start();
  }

  static void register(String baseUrl) throws IOException, InterruptedException {
    HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5))
        .proxy(HttpClient.Builder.NO_PROXY).build();
    String base = baseUrl.replaceAll("/+$", "");
    for (Map.Entry<String, String> e : BY_TOPIC.entrySet()) {
      String subject = e.getKey() + "-value";
      ObjectNode body = JsonSerde.MAPPER.createObjectNode();
      body.put("schemaType", "JSON");
      body.put("schema", schema(e.getValue()));
      HttpResponse<String> r = http.send(HttpRequest.newBuilder(
              URI.create(base + "/subjects/" + subject + "/versions"))
          .header("Content-Type", "application/vnd.schemaregistry.v1+json")
          .POST(HttpRequest.BodyPublishers.ofString(body.toString()))
          .timeout(Duration.ofSeconds(10)).build(), HttpResponse.BodyHandlers.ofString());
      if (r.statusCode() / 100 != 2) {
        throw new IOException(subject + ": HTTP " + r.statusCode() + " " + r.body());
      }
      HttpResponse<String> c = http.send(HttpRequest.newBuilder(
              URI.create(base + "/config/" + subject))
          .header("Content-Type", "application/vnd.schemaregistry.v1+json")
          .PUT(HttpRequest.BodyPublishers.ofString("{\"compatibility\":\"BACKWARD\"}"))
          .timeout(Duration.ofSeconds(10)).build(), HttpResponse.BodyHandlers.ofString());
      if (c.statusCode() / 100 != 2) {
        throw new IOException(subject + " compatibility: HTTP " + c.statusCode() + " " + c.body());
      }
      LOG.info("Schema for {} registered: {}", subject, r.body());
    }
  }
}
