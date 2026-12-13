package io.avian.ingest.inbox;

import io.avian.common.ControlFollower;
import io.avian.common.csv.CsvReader;
import io.avian.common.csv.CsvRow;
import io.avian.common.model.LedgerEntry;
import io.avian.ingest.IngestConfiguration;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import org.apache.kafka.common.KafkaException;

/**
 * Sends one claimed file to Kafka in chunks. Each chunk is one transaction that also carries a
 * ledger record ("lines 1..N of claim X are done"), so after a crash the file resumes exactly where
 * the last commit ended.
 */
final class FileProcessor {
  private final IngestConfiguration cfg;
  private final IngestStats stats;
  private final IngestProducer producer;
  private final IngestLedger ledger;
  private final ControlFollower control;
  private final InboxResetHandler resets;
  private final InboxOutcomes outcomes;

  FileProcessor(IngestConfiguration cfg, IngestStats stats, IngestProducer producer,
      IngestLedger ledger, ControlFollower control, InboxResetHandler resets,
      InboxOutcomes outcomes) {
    this.cfg = cfg;
    this.stats = stats;
    this.producer = producer;
    this.ledger = ledger;
    this.control = control;
    this.resets = resets;
    this.outcomes = outcomes;
  }

  void process(InboxSource s, Path claimed) throws IOException {
    ClaimName name = ClaimName.parse(claimed);
    if (name == null) {
      outcomes.fail(s, claimed, claimed.getFileName().toString(), "unrecognized claim name");
      return;
    }
    String claimId = name.claimId();
    long gen = name.gen();
    String original = name.original();

    if (gen != control.currentResetId() && !resets.keepsRows(s, gen)) {
      outcomes.discard(s, claimed, original, "claimed under reset generation " + gen);
      return;
    }

    LedgerEntry progress = ledger.get(claimId).orElse(null);
    if (progress != null && progress.complete()) {
      outcomes.finish(s, claimed, original, progress, 0); // crashed after commit, before the move
      return;
    }

    long started = System.currentTimeMillis();
    try (CsvReader reader = new CsvReader(Files.newBufferedReader(claimed,
        StandardCharsets.UTF_8))) {
      try {
        s.handler().validateHeader(reader.header());
      } catch (IllegalArgumentException e) {
        outcomes.fail(s, claimed, original, e.getMessage());
        return;
      }
      reader.skip(progress == null ? 0 : progress.linesCommitted());
      LedgerEntry last = progress;
      boolean complete;
      do {
        last = sendChunk(s, reader, claimId, gen, original, last);
        complete = last.complete();
      } while (!complete);
    } catch (ResetDuringFile e) {
      outcomes.discard(s, claimed, original,
          "reset " + control.currentResetId() + " arrived mid-file");
      return;
    } catch (UncheckedIOException e) {
      throw e.getCause();
    }

    outcomes.finish(s, claimed, original, ledger.get(claimId).orElseThrow(),
        System.currentTimeMillis() - started);
  }

  /** One transaction: up to chunkSize rows plus the ledger entry saying how far the file got. */
  private LedgerEntry sendChunk(InboxSource s, CsvReader reader, String claimId, long gen,
      String original, LedgerEntry before) throws IOException {
    long committed = before == null ? 0 : before.linesCommitted();
    long accepted = before == null ? 0 : before.accepted();
    long rejected = before == null ? 0 : before.rejected();
    // null: every row counts. Otherwise only these species' rows (a Clear retained them).
    Set<String> only = gen == control.currentResetId() ? null : resets.surviving(gen);
    if (only != null && (only.isEmpty() || !s.handler().perSpecies())) {
      throw new ResetDuringFile();
    }
    List<String> rejectLines = new ArrayList<>();
    int n = 0;
    int dropped = 0;
    LedgerEntry entry;
    producer.beginTransaction();
    try {
      while (n < cfg.getChunkSize() && reader.hasNext()) {
        CsvRow row = reader.next();
        n++;
        MappedRow mapped = s.handler().map(row, claimId, gen);
        if (mapped.accepted() && only != null && !only.contains(mapped.species())) {
          dropped++; // a Clear since this file was claimed didn't keep this species
        } else if (mapped.accepted()) {
          producer.send(mapped.record());
          accepted++;
        } else {
          rejected++;
          rejectLines.add(row.fileLine() + ",\"" + mapped.rejectReason().replace("\"", "'")
              + "\"");
        }
      }
      committed += n;
      entry = new LedgerEntry(claimId, s.name(), original, gen, committed, accepted, rejected,
          !reader.hasNext(), cfg.getInstanceId(), System.currentTimeMillis());
      producer.sendLedger(entry);
      producer.commitTransaction();
      ledger.put(entry);
      stats.transactions.incrementAndGet();
      stats.accepted.addAndGet(n - rejectLines.size() - dropped);
      stats.droppedByReset.addAndGet(dropped);
      stats.rejected.addAndGet(rejectLines.size());
    } catch (KafkaException e) {
      producer.abortQuietly();
      throw e;
    }
    outcomes.appendRejects(s, claimId, original, rejectLines);
    return entry;
  }
}
