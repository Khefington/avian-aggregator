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

/**
 * Reads sighting CSV files and sends each row to avian.sightings.raw, keyed by "hexagon|species".
 */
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
    // A row without a time gets the time it is read. The made-up id of a row is the same each time
    // the file is read.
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
