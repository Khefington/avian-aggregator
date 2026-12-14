package io.avian.loadgen;

import com.fasterxml.jackson.databind.SerializationFeature;
import io.avian.common.geo.H3Cells;
import io.avian.common.serde.JsonSerde;
import io.avian.common.sim.ChecklistRow;
import io.avian.common.sim.ExpectedCounts;
import io.avian.common.sim.FixRow;
import io.avian.common.sim.ScenarioCsv;
import io.avian.common.sim.ScenarioModel;
import io.avian.common.sim.SightingRow;
import io.avian.common.sim.TagModel;
import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * A command-line tool that writes simulated checklist and sighting CSV files into the inbox, plus
 * the exact totals the app must end up with (the answer key). The same seed always gives the same
 * files. For example:
 *
 *     java -jar avian-loadgen.jar --count 30000 --seed 42 --inbox /data/inbox \
 *         --expected /data/inbox/_expected/seed42.json
 *
 * It writes checklists/NAME.csv (effort) and sightings/NAME.csv (exactly --count valid
 * sightings, plus --invalid deliberately broken rows that must be rejected).
 */
public final class GenerateSightings {

  public static void main(String[] args) throws IOException {
    Map<String, String> a = parseArgs(args);
    int count = Integer.parseInt(a.getOrDefault("count", "30000"));
    long seed = Long.parseLong(a.getOrDefault("seed", "42"));
    int invalid = Integer.parseInt(a.getOrDefault("invalid", "25"));
    int res = Integer.parseInt(a.getOrDefault("h3-res", "4"));
    boolean effort = !a.containsKey("no-effort");
    int fixes = Integer.parseInt(a.getOrDefault("fixes", String.valueOf(count / 100)));
    int tags = Integer.parseInt(a.getOrDefault("tags", "200"));
    Path inbox = Path.of(a.getOrDefault("inbox", "./inbox"));
    String name = a.getOrDefault("name", "scenario-seed" + seed);
    Path expectedPath = Path.of(a.getOrDefault("expected",
        inbox.resolve("_expected").resolve(name + ".json").toString()));

    ExpectedCounts expected = new ExpectedCounts(new H3Cells(res));
    writeTelemetry(fixes, tags, seed, inbox, name, expected);
    write(count, seed, invalid, effort, inbox, name, expected);

    Map<String, Object> doc = new LinkedHashMap<>();
    doc.put("seed", seed);
    doc.put("name", name);
    doc.put("h3Resolution", res);
    doc.put("invalidRows", invalid);
    doc.put("writtenAtEpochMs", System.currentTimeMillis());
    doc.putAll(expected.toDocument());
    if (expectedPath.getParent() != null) {
      Files.createDirectories(expectedPath.getParent());
    }
    JsonSerde.MAPPER.copy().enable(SerializationFeature.INDENT_OUTPUT)
        .writeValue(expectedPath.toFile(), doc);
    System.out.printf(Locale.ROOT,
        "Wrote %d sightings (+%d invalid), %d checklists (%d observer-minutes) and %d GPS fixes "
            + "to %s%nExpected counts: %s%n",
        expected.sightings(), invalid, expected.checklists(), expected.minutes(),
        expected.fixes(), inbox, expectedPath);
  }

  /** GPS fixes from simulated tagged birds, plus one bad row that must be rejected. */
  static void writeTelemetry(int fixes, int tags, long seed, Path inbox, String name,
      ExpectedCounts expected) throws IOException {
    if (fixes <= 0) {
      return;
    }
    Path dir = inbox.resolve("telemetry");
    Files.createDirectories(dir);
    TagModel tagModel = new TagModel(seed, tags);
    long t = System.currentTimeMillis() - fixes * 1000L; // one fix per second, ending now
    Path tmp = dir.resolve(name + ".csv.tmp");
    try (BufferedWriter w = Files.newBufferedWriter(tmp, StandardCharsets.UTF_8)) {
      w.write(ScenarioCsv.TELEMETRY_HEADER);
      for (int i = 0; i < fixes; i++) {
        FixRow f = tagModel.nextFix(t + i * 1000L);
        w.write(ScenarioCsv.fix(f));
        expected.addFix(f);
      }
      w.write("TAG-BAD,Mallard,123.0,-90.0,2026-01-01T00:00:00Z\n");
    }
    Files.move(tmp, dir.resolve(name + ".csv"), StandardCopyOption.ATOMIC_MOVE);
  }

  static void write(int count, long seed, int invalid, boolean effort, Path inbox, String name,
      ExpectedCounts expected) throws IOException {
    Path sightingsDir = inbox.resolve("sightings");
    Path checklistsDir = inbox.resolve("checklists");
    Files.createDirectories(sightingsDir);
    if (effort) {
      Files.createDirectories(checklistsDir);
    }
    ScenarioModel model = new ScenarioModel(seed);
    long now = System.currentTimeMillis();

    Path sTmp = sightingsDir.resolve(name + ".csv.tmp");
    Path cTmp = checklistsDir.resolve(name + ".csv.tmp");
    try (BufferedWriter s = Files.newBufferedWriter(sTmp, StandardCharsets.UTF_8);
         BufferedWriter c = effort ? Files.newBufferedWriter(cTmp, StandardCharsets.UTF_8) : null) {
      s.write(ScenarioCsv.SIGHTINGS_HEADER);
      if (c != null) {
        c.write(ScenarioCsv.CHECKLISTS_HEADER);
      }
      long written = 0;
      while (written < count) {
        ChecklistRow cl = model.nextChecklist(now);
        if (c != null) {
          c.write(ScenarioCsv.checklist(cl));
          expected.addChecklist(cl);
        }
        List<SightingRow> rows = cl.sightings();
        for (int i = 0; i < rows.size() && written < count; i++, written++) {
          s.write(ScenarioCsv.sighting(rows.get(i), cl.checklistId()));
          expected.addSighting(rows.get(i));
        }
      }
      for (int i = 0; i < invalid; i++) {
        // Bad rows must be rejected and never counted.
        s.write(switch (i % 5) {
          case 0 -> "bad-" + i + ",,40.0,-100.0,,1,,\n";
          case 1 -> "bad-" + i + ",Mallard,not-a-number,-100.0,,1,,\n";
          case 2 -> "bad-" + i + ",Mallard,95.0,-100.0,,1,,\n";
          case 3 -> "bad-" + i + ",Mallard,40.0,-100.0,,0,,\n";
          default -> "bad-" + i + ",Mallard,40.0\n";
        });
      }
    }
    // Checklists first, then sightings. Each file is renamed into place in one step, so the ingest
    // service never sees half a file.
    if (effort) {
      Files.move(cTmp, checklistsDir.resolve(name + ".csv"), StandardCopyOption.ATOMIC_MOVE);
    }
    Files.move(sTmp, sightingsDir.resolve(name + ".csv"), StandardCopyOption.ATOMIC_MOVE);
  }

  private static Map<String, String> parseArgs(String[] args) {
    Map<String, String> m = new LinkedHashMap<>();
    for (int i = 0; i < args.length; i++) {
      String arg = args[i];
      if (arg.equals("-h") || arg.equals("--help")) {
        System.out.println("Options: --count N --seed S --inbox DIR --name NAME --expected FILE "
            + "--invalid N --h3-res R --no-effort --fixes N (default count/100) --tags N");
        System.exit(0);
      }
      if (arg.equals("--no-effort")) {
        m.put("no-effort", "true");
        continue;
      }
      if (!arg.startsWith("--") || i + 1 >= args.length) {
        throw new IllegalArgumentException("Expected --key value, got " + arg);
      }
      m.put(arg.substring(2), args[++i]);
    }
    return m;
  }
}
