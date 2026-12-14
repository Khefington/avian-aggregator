package io.avian.common;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SpecVersion;
import com.networknt.schema.ValidationMessage;
import io.avian.common.metrics.ResourceSample;
import io.avian.common.model.AggEvent;
import io.avian.common.model.CellCount;
import io.avian.common.model.Checklist;
import io.avian.common.model.EffortCount;
import io.avian.common.model.Fix;
import io.avian.common.model.HistoryEvent;
import io.avian.common.model.LedgerEntry;
import io.avian.common.model.RawEvent;
import io.avian.common.model.ResetMarker;
import io.avian.common.model.RoutePlan;
import io.avian.common.model.Sighting;
import io.avian.common.model.Track;
import io.avian.common.model.Zone;
import io.avian.common.serde.JsonSerde;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

/**
 * Checks that every kind of message the services send matches the format (schema) registered for
 * its topic.
 */
class SchemaContractsTest {
  private static final JsonSchemaFactory FACTORY =
      JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V7);

  private static Set<ValidationMessage> check(String schema, Object record) {
    JsonSchema s = FACTORY.getSchema(SchemaContracts.schema(schema));
    JsonNode json = JsonSerde.MAPPER.valueToTree(record);
    return s.validate(json);
  }

  private static final RoutePlan ROUTE = new RoutePlan("TAG-0001", "Mallard", 1L, 60_001L,
      List.of(new double[] {-90, 29}, new double[] {-92, 40}, new double[] {-90, 52}));
  private static final Zone FLYWAY = Zone.polygon("fw-1", Zone.FLYWAY, "Central Flyway",
      List.of(new double[] {-100, 25}, new double[] {-95, 25}, new double[] {-95, 50},
          new double[] {-100, 25}), 1L);
  private static final Zone CIRCLE = Zone.circle("hpai-1", Zone.HPAI, "Control zone", -90, 35, 40,
      1L);

  @Test
  void everyTopicHasASchema() {
    for (String topic : List.of(Topics.RAW, Topics.AGG, Topics.EFFORT_RAW, Topics.EFFORT_AGG,
        Topics.HISTORY, Topics.INGEST_LEDGER, Topics.CONTROL, Topics.TRACKS_RAW, Topics.TRACKS_AGG,
        Topics.ZONES_RAW, Topics.ZONES_AGG, Topics.METRICS)) {
      assertThat(SchemaContracts.BY_TOPIC).containsKey(topic);
      assertThat(SchemaContracts.schema(SchemaContracts.BY_TOPIC.get(topic))).contains("$schema");
    }
  }

  @Test
  void rawRecordsMatch() {
    Sighting s = new Sighting("s1", "Mallard", 40, -100, 1L, 3, "o1", "84a");
    Checklist c = new Checklist("c1", "o1", 40, -100, 1L, 30, "84a");
    Fix f = new Fix("TAG-0001", "Mallard", 40, -100, 1L);
    ResetMarker m = new ResetMarker(5, "view-1", 12, List.of("Mallard"));
    for (RawEvent e : List.of(RawEvent.of(s, 0), RawEvent.of(c, 0), RawEvent.of(f, 3),
        RawEvent.of(m), RawEvent.of(ROUTE, 3), RawEvent.of(FLYWAY, 3), RawEvent.of(CIRCLE, 3))) {
      assertThat(check("raw-event", e)).as(e.type().name()).isEmpty();
    }
  }

  @Test
  void aggregateHistoryLedgerAndControlRecordsMatch() {
    CellCount cc = new CellCount("84a", "Mallard", 2, 5, 1L).carriedThroughClear();
    assertThat(check("agg-event", AggEvent.count(cc))).isEmpty();
    assertThat(check("agg-event", AggEvent.effort(new EffortCount("84a", 1, 30)))).isEmpty();
    assertThat(check("agg-event", AggEvent.reset(5, 3, 10))).isEmpty();
    assertThat(check("agg-event",
        AggEvent.track(Track.first(new Fix("T", "Mallard", 40, -100, 1L))))).isEmpty();
    assertThat(check("agg-event", AggEvent.track(Track.planned(ROUTE)))).isEmpty();
    assertThat(check("agg-event", AggEvent.zone(FLYWAY))).isEmpty();
    assertThat(check("resource-sample", new ResourceSample("view", "view-1", "node1", 0.4, 1.5,
        300_000_000L, 768_000_000L, 1.2, 2, 6_000_000_000L, 16_000_000_000L, 1L))).isEmpty();
    assertThat(check("history-event", HistoryEvent.sightings(5, 10_000, "84a", "Mallard", 1, 2)))
        .isEmpty();
    assertThat(check("history-event", HistoryEvent.carry(5, "84a", "Mallard", 1, 2, 3))).isEmpty();
    assertThat(check("history-event", HistoryEvent.reset(5, 3))).isEmpty();
    assertThat(check("ledger-entry",
        new LedgerEntry("c", "sightings", "f.csv", 0, 10, 9, 1, true, "1", 2L))).isEmpty();
    assertThat(check("reset-marker", new ResetMarker(5, "view-1", 12))).isEmpty();
  }

  @Test
  void theSchemasCatchABrokenRecord() {
    // The formats really check something: a sighting with an impossible latitude and no count is
    // refused.
    JsonNode bad = JsonSerde.MAPPER.createObjectNode().put("type", "SIGHTING").put("resetGen", 0)
        .set("sighting", JsonSerde.MAPPER.createObjectNode().put("species", "Mallard")
            .put("latitude", 123).put("longitude", -100).put("cell", "84a"));
    assertThat(FACTORY.getSchema(SchemaContracts.schema("raw-event")).validate(bad)).isNotEmpty();
  }
}
