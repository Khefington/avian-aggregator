package io.avian.ingest.inbox;

import io.avian.common.model.LedgerEntry;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Where a taken file ends up: processed/, failed/ or discarded/, plus its report of rejected lines.
 */
final class InboxOutcomes {
  private static final Logger LOG = LoggerFactory.getLogger(FileIngester.class);

  private final IngestStats stats;

  InboxOutcomes(IngestStats stats) {
    this.stats = stats;
  }

  void finish(InboxSource s, Path claimed, String original, LedgerEntry entry, long ms)
      throws IOException {
    InboxFiles.moveUnique(claimed, s.processed(), original);
    stats.filesCompleted.incrementAndGet();
    stats.lastFile.set(new FileReport(s.name(), original, entry.claimId(),
        entry.accepted(), entry.rejected(), ms, System.currentTimeMillis()));
    LOG.info("Ingested {}/{}: {} accepted, {} rejected in {} ms", s.name(), original,
        entry.accepted(), entry.rejected(), ms);
  }

  void fail(InboxSource s, Path claimed, String original, String reason) throws IOException {
    Path moved = InboxFiles.moveUnique(claimed, s.failed(), original);
    Files.writeString(moved.resolveSibling(moved.getFileName() + ".error.txt"), reason + "\n");
    stats.filesFailed.incrementAndGet();
    LOG.warn("Failed {}/{}: {}", s.name(), original, reason);
  }

  /**
   * Moves a file to discarded/ with a reason. Returns 0 if another instance took it first,
   * otherwise 1.
   */
  int discard(InboxSource s, Path file, String original, String reason) throws IOException {
    try {
      Path moved = InboxFiles.moveUnique(file, s.discarded(), original);
      Files.writeString(moved.resolveSibling(moved.getFileName() + ".reason.txt"), reason + "\n");
      LOG.info("Discarded {}/{}: {}", s.name(), original, reason);
      return 1;
    } catch (NoSuchFileException e) {
      return 0; // another instance took it in the meantime
    }
  }

  void appendRejects(InboxSource s, String claimId, String original, List<String> lines)
      throws IOException {
    if (lines.isEmpty()) {
      return;
    }
    Path file = s.rejects().resolve(claimId + "__" + original + ".rejects.csv");
    if (!Files.exists(file)) {
      Files.writeString(file, "file_line,reason\n", StandardOpenOption.CREATE);
    }
    Files.write(file, lines, StandardCharsets.UTF_8, StandardOpenOption.APPEND);
  }
}
