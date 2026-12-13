package io.avian.ingest.inbox;

import io.avian.common.Topics;
import io.avian.common.csv.CsvRow;
import io.avian.common.csv.SightingParseResult;
import io.avian.common.csv.SightingParser;
import io.avian.common.geo.H3Cells;
import io.avian.common.model.RawEvent;
import io.avian.common.serde.JsonSerde;
import java.util.List;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.Serializer;

/** Sightings CSV to {@code avian.sightings.raw}, keyed by {@code h3cell|species}. */
public final class SightingsCsvHandler implements SourceHandler {

  private final H3Cells cells;
  private final Serializer<RawEvent> serializer = JsonSerde.of(RawEvent.class).serializer();

  public SightingsCsvHandler(int h3Resolution) {
    this.cells = new H3Cells(h3Resolution);
  }

  @Override
  public void validateHeader(List<String> header) {
    SightingParser.validateHeader(header);
  }

  @Override
  public MappedRow map(CsvRow row, String claimId, long resetGen) {
    // Default observed_at to ingest time; the fallback id seed is stable across re-reads of a claim.
    SightingParser parser = new SightingParser(cells, System.currentTimeMillis());
    SightingParseResult result = parser.parse(row.values(), claimId + ":" + row.dataIndex());
    if (!result.accepted()) {
      return MappedRow.reject(result.reason());
    }
    RawEvent event = RawEvent.of(result.sighting(), resetGen);
    String key = result.sighting().key();
    return MappedRow.ok(new ProducerRecord<>(Topics.RAW, key, serializer.serialize(Topics.RAW, event)),
        result.sighting().species());
  }

  @Override
  public boolean perSpecies() {
    return true;
  }
}
