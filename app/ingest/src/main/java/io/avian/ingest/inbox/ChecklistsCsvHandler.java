package io.avian.ingest.inbox;

import io.avian.common.Topics;
import io.avian.common.csv.ChecklistParseResult;
import io.avian.common.csv.ChecklistParser;
import io.avian.common.csv.CsvRow;
import io.avian.common.geo.H3Cells;
import io.avian.common.model.RawEvent;
import io.avian.common.serde.JsonSerde;
import java.util.List;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.Serializer;

/** Reads checklist CSV files and sends each row to avian.effort.raw, keyed by hexagon. */
public final class ChecklistsCsvHandler implements SourceHandler {

  private final H3Cells cells;
  private final Serializer<RawEvent> serializer = JsonSerde.of(RawEvent.class).serializer();

  public ChecklistsCsvHandler(int h3Resolution) {
    this.cells = new H3Cells(h3Resolution);
  }

  @Override
  public void validateHeader(List<String> header) {
    ChecklistParser.validateHeader(header);
  }

  @Override
  public MappedRow map(CsvRow row, String claimId, long resetGen) {
    ChecklistParseResult r = new ChecklistParser(cells, System.currentTimeMillis())
        .parse(row.values(), claimId + ":" + row.dataIndex());
    if (!r.accepted()) {
      return MappedRow.reject(r.reason());
    }
    RawEvent event = RawEvent.of(r.checklist(), resetGen);
    return MappedRow.ok(new ProducerRecord<>(Topics.EFFORT_RAW, r.checklist().key(),
        serializer.serialize(Topics.EFFORT_RAW, event)));
  }
}
