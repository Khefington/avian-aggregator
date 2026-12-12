package io.avian.ingest;

import io.avian.common.Topics;
import io.avian.common.csv.CsvReader;
import io.avian.common.csv.FixParser;
import io.avian.common.model.RawEvent;
import io.avian.common.serde.JsonSerde;
import java.util.List;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.Serializer;

/** GPS telemetry CSV to {@code avian.tracks.raw}, keyed by tag id (one bird stays in order). */
public final class TelemetryCsvHandler implements SourceHandler {
  private final Serializer<RawEvent> serializer = JsonSerde.of(RawEvent.class).serializer();

  @Override
  public void validateHeader(List<String> header) {
    FixParser.validateHeader(header);
  }

  @Override
  public Mapped map(CsvReader.Row row, String claimId, long resetGen) {
    FixParser.Result r = FixParser.parse(row.values());
    if (!r.accepted()) {
      return Mapped.reject(r.reason());
    }
    RawEvent event = RawEvent.of(r.fix(), resetGen);
    return Mapped.ok(new ProducerRecord<>(Topics.TRACKS_RAW, r.fix().tagId(),
        serializer.serialize(Topics.TRACKS_RAW, event)), r.fix().species());
  }

  @Override
  public boolean perSpecies() {
    return true;
  }
}
