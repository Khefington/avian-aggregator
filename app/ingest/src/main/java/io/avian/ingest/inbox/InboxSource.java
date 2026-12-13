package io.avian.ingest.inbox;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

/** One watched subdirectory of the inbox, with its handler and work directories. */
record InboxSource(SourceConfig config, SourceHandler handler, Path inbox, Path processing,
    Path processed, Path rejects, Path failed, Path discarded) {

  static InboxSource of(SourceConfig sc, Path root, String instanceId, int h3Resolution) {
    Path inbox = root.resolve(sc.getSubdirectory());
    SourceHandler handler = switch (sc.getFormat()) {
      case SIGHTINGS_CSV -> new SightingsCsvHandler(h3Resolution);
      case CHECKLISTS_CSV -> new ChecklistsCsvHandler(h3Resolution);
      case TELEMETRY_CSV -> new TelemetryCsvHandler();
    };
    return new InboxSource(sc, handler, inbox,
        inbox.resolve("processing").resolve(instanceId),
        inbox.resolve("processed"), inbox.resolve("rejects"),
        inbox.resolve("failed"), inbox.resolve("discarded"));
  }

  String name() {
    return config.getSubdirectory();
  }

  void createDirectories() throws IOException {
    for (Path dir : List.of(inbox, processing, processed, rejects, failed, discarded)) {
      Files.createDirectories(dir);
    }
  }

  /** A finished input file (writers write *.tmp, then rename to the suffix). */
  boolean isInput(Path p) {
    return Files.isRegularFile(p) && p.getFileName().toString().endsWith(config.getFileSuffix());
  }
}
