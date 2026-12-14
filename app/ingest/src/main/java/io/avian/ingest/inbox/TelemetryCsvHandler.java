package io.avian.ingest.inbox;

import io.avian.common.Topics;
import io.avian.common.csv.CsvRow;
import io.avian.common.csv.FixParseResult;
import io.avian.common.csv.FixParser;
import io.avian.common.model.RawEvent;
import io.avian.common.serde.JsonSerde;
import java.util.List;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.Serializer;

/**
 * Reads GPS telemetry CSV files and sends each row to avian.tracks.raw, keyed by tag id so each
 * bird's fixes stay in order.
 */
public final class TelemetryCsvHandler implements SourceHandler {
  private final Serializer<RawEvent> serializer = JsonSerde.of(RawEvent.class).serializer();

  @Override
  public void validateHeader(List<String> header) {
    FixParser.validateHeader(header);
  }

  @Override
  public MappedRow map(CsvRow row, String claimId, long resetGen) {
    FixParseResult r = FixParser.parse(row.values());
    if (!r.accepted()) {
      return MappedRow.reject(r.reason());
    }
    RawEvent event = RawEvent.of(r.fix(), resetGen);
    return MappedRow.ok(new ProducerRecord<>(Topics.TRACKS_RAW, r.fix().tagId(),
        serializer.serialize(Topics.TRACKS_RAW, event)), r.fix().species());
  }

  @Override
  public boolean perSpecies() {
    return true;
  }
}
