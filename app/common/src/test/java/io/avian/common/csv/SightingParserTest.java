package io.avian.common.csv;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.avian.common.geo.H3Cells;
import java.io.BufferedReader;
import java.io.StringReader;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Tests reading sighting rows: what is accepted, what is rejected and why, and how species names
 * are tidied.
 */
class SightingParserTest {

  private final SightingParser parser = new SightingParser(new H3Cells(4), 1_000L);

  private static List<CsvRow> rows(String csv) throws Exception {
    try (CsvReader r = new CsvReader(new BufferedReader(new StringReader(csv)))) {
      List<CsvRow> out = new ArrayList<>();
      while (r.hasNext()) {
        out.add(r.next());
      }
      return out;
    }
  }

  @Test
  void parsesQuotedFieldsAndNormalizesSpecies() throws Exception {
    var row = rows("""
        sighting_id,species,latitude,longitude,observed_at,count,observer_id
        a1,"  red-tailed   HAWK ",41.88,-87.63,2026-05-01T12:00:00Z,3,"obs, 7"
        """).get(0);

    var result = parser.parse(row.values(), "seed");

    assertThat(result.accepted()).isTrue();
    var s = result.sighting();
    assertThat(s.species()).isEqualTo("Red-tailed Hawk");
    assertThat(s.count()).isEqualTo(3);
    assertThat(s.observerId()).isEqualTo("obs, 7");
    assertThat(s.cell()).isEqualTo(new H3Cells(4).cellOf(41.88, -87.63));
    assertThat(s.key()).isEqualTo(s.cell() + "|Red-tailed Hawk");
  }

  @Test
  void rejectsBadRowsWithReasons() throws Exception {
    var r = rows("""
        species,latitude,longitude,count
        ,40,-100,1
        Robin,abc,-100,1
        Robin,95,-100,1
        Robin,40,-100,0
        Robin,40
        Pipe|Bird,40,-100,1
        """);

    assertThat(r).extracting(row -> parser.parse(row.values(), "x").reason())
        .containsExactly(
            "species is blank",
            "latitude/longitude not numeric",
            "latitude out of range: 95.0",
            "count out of range: 0",
            "field count: 2 fields, expected 4",
            "species may not contain '|'");
  }

  @Test
  void blankLinesAreSkippedButCountedInFileLines() throws Exception {
    var r = rows("species,latitude,longitude\nA,1,1\n\nB,2,2\n");
    assertThat(r).extracting(CsvRow::dataIndex).containsExactly(1L, 2L);
    assertThat(r).extracting(CsvRow::fileLine).containsExactly(2L, 4L);
  }

  @Test
  void missingIdIsDeterministic() throws Exception {
    var row = rows("species,latitude,longitude\nRobin,40,-100\n").get(0);
    String a = parser.parse(row.values(), "claim-1:1").sighting().sightingId();
    String b = parser.parse(row.values(), "claim-1:1").sighting().sightingId();
    assertThat(a).isEqualTo(b);
  }

  @Test
  void headerValidation() {
    assertThatThrownBy(() -> SightingParser.validateHeader(List.of("species", "lat", "lon")))
        .hasMessageContaining("latitude");
  }
}
