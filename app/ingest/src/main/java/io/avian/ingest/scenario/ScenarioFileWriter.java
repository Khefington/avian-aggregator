package io.avian.ingest.scenario;

import io.avian.common.sim.ScenarioCsv;
import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * FILES mode: turns each batch into a checklists file, a sightings file and (with fixes) a
 * telemetry file in the inbox. Each is written as *.csv.tmp and then renamed, so the ingest service
 * never sees half a file.
 */
final class ScenarioFileWriter {
  private final Path inboxRoot;
  private final SentMessages sent;

  ScenarioFileWriter(Path inboxRoot, SentMessages sent) {
    this.inboxRoot = inboxRoot;
    this.sent = sent;
  }

  /** Writes the batch's files and returns how many it wrote. */
  int write(String runId, ScenarioBatch b) throws IOException {
    String name = String.format(Locale.ROOT, "scenario-%s-%d", runId, System.currentTimeMillis());
    if (!b.fixes().isEmpty()) {
      write(inboxRoot.resolve("telemetry"), name, ScenarioCsv.TELEMETRY_HEADER,
          b.fixes().stream().map(ScenarioCsv::fix).toList());
    }
    // Checklists first, so effort is never behind the sightings it explains.
    write(inboxRoot.resolve("checklists"), name, ScenarioCsv.CHECKLISTS_HEADER,
        b.checklists().stream().map(ScenarioCsv::checklist).toList());
    List<String> lines = new ArrayList<>(b.sightings().size());
    for (int i = 0; i < b.sightings().size(); i++) {
      lines.add(ScenarioCsv.sighting(b.sightings().get(i), b.sightingChecklist().get(i)));
    }
    write(inboxRoot.resolve("sightings"), name, ScenarioCsv.SIGHTINGS_HEADER, lines);
    sent.toFiles(b.fileMessages());
    return b.fixes().isEmpty() ? 2 : 3;
  }

  private static void write(Path dir, String name, String header, List<String> lines)
      throws IOException {
    Files.createDirectories(dir);
    Path tmp = dir.resolve(name + ".csv.tmp");
    try (BufferedWriter w = Files.newBufferedWriter(tmp, StandardCharsets.UTF_8)) {
      w.write(header);
      for (String l : lines) {
        w.write(l);
      }
    }
    Files.move(tmp, dir.resolve(name + ".csv"), StandardCopyOption.ATOMIC_MOVE);
  }
}
