package io.avian.ingest;

import io.avian.common.ControlFollower;
import io.avian.common.KafkaSettings;
import io.avian.common.TopicBootstrap;
import io.avian.common.Topics;
import io.avian.common.csv.CsvReader;
import io.avian.common.model.LedgerEntry;
import io.avian.common.serde.JsonSerde;
import io.dropwizard.lifecycle.Managed;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.OutOfOrderSequenceException;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Turns files in the inbox into Kafka records, exactly once.
 *
 * <h2>Directory layout per source</h2>
 *
 * <pre>
 * {inboxRoot}/{subdirectory}/            new files land here (write *.tmp, then rename to *.csv)
 *   processing/{instanceId}/             claimed by this replica: {claimId}__g{resetGen}__{name}
 *   processed/                           fully committed files
 *   rejects/                             per-file list of rejected lines and why
 *   failed/                              unreadable files, with a .error.txt
 *   discarded/                           files thrown away because a reset happened first
 * </pre>
 *
 * <h2>Why a file is counted exactly once</h2>
 *
 * <ol>
 *   <li><b>Claim</b>: an atomic rename into {@code processing/}. Only one replica can win it.
 *   <li><b>Commit</b>: each chunk of lines is sent in one Kafka transaction <em>together with</em> a
 *       ledger record saying "lines 1..N of claim X are done". Both commit, or neither does.
 *   <li><b>Recover</b>: after a crash, the claimed file is still in {@code processing/}; the ledger
 *       says where to resume. A stable {@code transactional.id} lets Kafka fence any zombie.
 * </ol>
 *
 * <h2>Why nothing from before a reset is counted after it</h2>
 *
 * <p>Every record carries the reset generation its file was claimed under. When this ingester sees
 * a new reset it stops the current file at the next chunk boundary, moves everything claimed or
 * waiting to {@code discarded/}, and only then claims new files under the new generation. The
 * aggregator independently drops any sighting whose generation doesn't match, which covers the
 * window before this ingester notices the reset.
 *
 * <p><b>Clear with retain.</b> If every reset since a file's generation retained some species
 * ({@link io.avian.common.model.ResetChain#survivingSince}), the file is not discarded: it is
 * finished under its <em>old</em> generation with only the retained species' rows sent. The
 * aggregator applies the same rule to those stamps, so both sides agree. Observer-effort files have
 * no species and are always discarded.
 */
public final class FileIngester implements Managed {
  private static final Logger LOG = LoggerFactory.getLogger(FileIngester.class);
  private static final Pattern CLAIMED =
      Pattern.compile("^([0-9a-f-]{36})__g(\\d+)__(.+)$");
  private static final String RESET_HANDLED_PREFIX = "__reset_handled__|";

  /** One watched subdirectory with its handler and work directories. */
  record Source(SourceConfig config, SourceHandler handler, Path inbox, Path processing,
      Path processed, Path rejects, Path failed, Path discarded) {
    String name() {
      return config.getSubdirectory();
    }
  }

  /** Thrown inside a file loop when a reset makes the rest of the file obsolete. */
  private static final class ResetDuringFile extends RuntimeException {
    ResetDuringFile() {
      super(null, null, false, false);
    }
  }

  private final IngestConfiguration cfg;
  private final IngestStats stats;
  private final List<Source> sources = new ArrayList<>();
  private final Serializer<LedgerEntry> ledgerSer = JsonSerde.of(LedgerEntry.class).serializer();

  private KafkaProducer<String, byte[]> producer;
  private IngestLedger ledger;
  private ControlFollower control;
  private ScheduledExecutorService exec;
  private volatile long handledResetId;
  private volatile boolean fatal;
  /** Input files seen waiting at the last scan, per source (inbox, not yet claimed). */
  private final java.util.Map<String, Integer> waiting = new java.util.concurrent.ConcurrentHashMap<>();

  public FileIngester(IngestConfiguration cfg, IngestStats stats) {
    this.cfg = cfg;
    this.stats = stats;
    Path root = Path.of(cfg.getInboxRoot());
    for (SourceConfig sc : cfg.getSources()) {
      Path inbox = root.resolve(sc.getSubdirectory());
      SourceHandler handler = switch (sc.getFormat()) {
        case SIGHTINGS_CSV -> new SightingsCsvHandler(cfg.getH3Resolution());
        case CHECKLISTS_CSV -> new ChecklistsCsvHandler(cfg.getH3Resolution());
        case TELEMETRY_CSV -> new TelemetryCsvHandler();
      };
      sources.add(new Source(sc, handler, inbox,
          inbox.resolve("processing").resolve(cfg.getInstanceId()),
          inbox.resolve("processed"), inbox.resolve("rejects"),
          inbox.resolve("failed"), inbox.resolve("discarded")));
    }
  }

  /** Files waiting in each source's inbox at the last scan: the FILES-mode part of the backlog. */
  public java.util.Map<String, Integer> waitingFiles() {
    return java.util.Map.copyOf(waiting);
  }

  public boolean isHealthy() {
    return !fatal && producer != null;
  }

  public long handledResetId() {
    return handledResetId;
  }

  /** Every reset this ingester has seen, in log order. */
  public io.avian.common.model.ResetChain resetChain() {
    return control == null ? io.avian.common.model.ResetChain.empty() : control.chain();
  }

  /** True once this ingester has seen the given reset on the control topic. */
  public boolean knowsReset(long resetId) {
    return control != null
        && control.chain().markers().stream().anyMatch(m -> m.resetId() == resetId);
  }

  /** Latest committed reset (0 if none); what new data must be stamped with. */
  public long currentResetId() {
    return control == null ? 0 : control.currentResetId();
  }

  @Override
  public void start() throws Exception {
    KafkaSettings kafka = cfg.getKafka();
    TopicBootstrap.ensureTopics(kafka);
    for (Source s : sources) {
      for (Path dir : List.of(s.inbox(), s.processing(), s.processed(), s.rejects(), s.failed(),
          s.discarded())) {
        Files.createDirectories(dir);
      }
    }

    producer = new KafkaProducer<>(producerProps(kafka));
    // Aborts anything a previous incarnation with the same transactional.id left open, and fences it.
    producer.initTransactions();

    ledger = IngestLedger.load(kafka, kafka.startupTimeout());
    handledResetId = ledger.get(RESET_HANDLED_PREFIX + cfg.getInstanceId())
        .map(LedgerEntry::resetGen).orElse(0L);

    control = new ControlFollower(kafka, "ingest-" + cfg.getInstanceId()).start();
    control.awaitCaughtUp(kafka.startupTimeout());

    exec = Executors.newSingleThreadScheduledExecutor(r -> new Thread(r, "file-ingester"));
    exec.scheduleWithFixedDelay(this::pollSafely, 0, cfg.getPollIntervalMs(),
        TimeUnit.MILLISECONDS);
    LOG.info("Ingester {} watching {} (reset generation {})", cfg.getInstanceId(),
        sources.stream().map(Source::inbox).toList(), control.currentResetId());
  }

  @Override
  public void stop() throws Exception {
    if (exec != null) {
      exec.shutdown();
      exec.awaitTermination(30, TimeUnit.SECONDS);
    }
    if (control != null) {
      control.close();
    }
    if (producer != null) {
      producer.close(Duration.ofSeconds(10));
    }
  }

  private Properties producerProps(KafkaSettings kafka) {
    Properties p = kafka.baseProperties();
    p.put(ProducerConfig.CLIENT_ID_CONFIG, "avian-ingest-" + cfg.getInstanceId());
    p.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "avian-ingest-" + cfg.getInstanceId());
    p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
    p.put(ProducerConfig.ACKS_CONFIG, "all");
    p.put(ProducerConfig.LINGER_MS_CONFIG, "10");
    p.put(ProducerConfig.BATCH_SIZE_CONFIG, String.valueOf(128 * 1024));
    p.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
    p.put(ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, String.valueOf(cfg.getTransactionTimeoutMs()));
    p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
    return kafka.withOverrides(p);
  }

  // ---------------------------------------------------------------- polling

  private void pollSafely() {
    if (fatal) {
      return;
    }
    try {
      handleResetIfNeeded();
      for (Source s : sources) {
        resumeClaimed(s);
        claimNew(s);
      }
      stats.lastError.set(null);
    } catch (ProducerFencedException | OutOfOrderSequenceException | AuthorizationException e) {
      // Unrecoverable for this producer: another live replica has our transactional.id, or we lost
      // sequence state. Stop and let the health check fail so the orchestrator restarts us.
      fatal = true;
      stats.lastError.set("FATAL " + e);
      LOG.error("Fatal producer error; ingester stopped, health check will fail", e);
    } catch (Exception e) {
      stats.lastError.set(e.toString());
      LOG.warn("Ingest poll failed; will retry on next poll", e);
    }
  }

  /** Species whose rows still count for data stamped {@code gen}: null = all, empty = none. */
  private Set<String> surviving(long gen) {
    return control.chain().survivingSince(gen);
  }

  private void handleResetIfNeeded() throws IOException {
    long current = control.currentResetId();
    if (current == handledResetId) {
      return;
    }
    // Files that landed before the Clear was requested were "sent in" before it. Using the request
    // time (the marker id), not when this process noticed, keeps files written while the reset was
    // still propagating. min() guards against a requester whose clock runs ahead of this node.
    long cutoff = Math.min(current, control.observedAtLocalMs());
    Set<String> keep = surviving(handledResetId);
    int discarded = 0;
    int kept = 0;
    for (Source s : sources) {
      boolean partial = s.handler().perSpecies() && keep != null && !keep.isEmpty();
      for (Path claimed : list(s.processing())) {
        Matcher m = CLAIMED.matcher(claimed.getFileName().toString());
        long gen = m.matches() ? Long.parseLong(m.group(2)) : -1;
        Set<String> k = gen < 0 ? Set.of() : surviving(gen);
        if (s.handler().perSpecies() && k != null && !k.isEmpty()) {
          kept++; // finished later under its old generation, retained species only
        } else {
          discarded += discard(s, claimed, originalName(claimed), "claimed before reset " + current);
        }
      }
      for (Path waiting : list(s.inbox())) {
        if (isInput(s, waiting) && Files.getLastModifiedTime(waiting).toMillis() <= cutoff) {
          if (partial) {
            // Claim it under the generation it arrived in; its retained rows still count.
            Path target = s.processing().resolve(
                UUID.randomUUID() + "__g" + handledResetId + "__" + waiting.getFileName());
            try {
              Files.move(waiting, target, StandardCopyOption.ATOMIC_MOVE);
              kept++;
            } catch (NoSuchFileException e) {
              // another replica took it
            }
          } else {
            discarded += discard(s, waiting, waiting.getFileName().toString(),
                "arrived before reset " + current);
          }
        }
      }
    }
    // Record that this instance handled the reset, so a restart doesn't purge newer files.
    LedgerEntry marker = new LedgerEntry(RESET_HANDLED_PREFIX + cfg.getInstanceId(), "", "",
        current, 0, 0, 0, true, cfg.getInstanceId(), System.currentTimeMillis());
    producer.beginTransaction();
    try {
      producer.send(new ProducerRecord<>(Topics.INGEST_LEDGER, marker.claimId(),
          ledgerSer.serialize(Topics.INGEST_LEDGER, marker)));
      producer.commitTransaction();
    } catch (KafkaException e) {
      abortQuietly();
      throw e;
    }
    ledger.put(marker);
    handledResetId = current;
    LOG.info("Handled reset {}: discarded {} file(s) received before it, kept {} for retained "
        + "species {}", current, discarded, kept, control.latest().retainSpecies());
  }

  private void resumeClaimed(Source s) throws IOException {
    for (Path claimed : list(s.processing())) {
      process(s, claimed);
    }
  }

  private void claimNew(Source s) throws IOException {
    long settledBefore = System.currentTimeMillis() - s.config().getMinFileAgeMs();
    List<Path> inputs = list(s.inbox()).stream().filter(p -> isInput(s, p)).toList();
    waiting.put(s.config().getSubdirectory(), inputs.size());
    List<Path> candidates = inputs.stream()
        .filter(p -> modifiedAt(p) <= settledBefore)
        .sorted().toList();
    for (Path file : candidates) {
      if (control.currentResetId() != handledResetId) {
        return; // a reset arrived mid-scan; handle it on the next poll before claiming more
      }
      String claimName = UUID.randomUUID() + "__g" + handledResetId + "__" + file.getFileName();
      Path target = s.processing().resolve(claimName);
      try {
        Files.move(file, target, StandardCopyOption.ATOMIC_MOVE);
      } catch (NoSuchFileException e) {
        continue; // another replica claimed it first
      } catch (AtomicMoveNotSupportedException e) {
        throw new IllegalStateException("Inbox and processing dirs must be on one filesystem", e);
      }
      process(s, target);
    }
  }

  // ---------------------------------------------------------------- one file

  private void process(Source s, Path claimed) throws IOException {
    Matcher m = CLAIMED.matcher(claimed.getFileName().toString());
    if (!m.matches()) {
      fail(s, claimed, claimed.getFileName().toString(), "unrecognized claim name");
      return;
    }
    String claimId = m.group(1);
    long gen = Long.parseLong(m.group(2));
    String original = m.group(3);

    if (gen != control.currentResetId() && !keepsRows(s, gen)) {
      discard(s, claimed, original, "claimed under reset generation " + gen);
      return;
    }

    LedgerEntry progress = ledger.get(claimId).orElse(null);
    if (progress != null && progress.complete()) {
      finish(s, claimed, original, progress, 0); // crashed after commit, before the move
      return;
    }

    long started = System.currentTimeMillis();
    long committed = progress == null ? 0 : progress.linesCommitted();
    long accepted = progress == null ? 0 : progress.accepted();
    long rejected = progress == null ? 0 : progress.rejected();

    try (CsvReader reader = new CsvReader(Files.newBufferedReader(claimed,
        StandardCharsets.UTF_8))) {
      try {
        s.handler().validateHeader(reader.header());
      } catch (IllegalArgumentException e) {
        fail(s, claimed, original, e.getMessage());
        return;
      }
      reader.skip(committed);

      boolean complete;
      do {
        // null: every row counts. Otherwise only these species' rows (a Clear retained them).
        Set<String> only = gen == control.currentResetId() ? null : surviving(gen);
        if (only != null && (only.isEmpty() || !s.handler().perSpecies())) {
          throw new ResetDuringFile();
        }
        List<String> rejectLines = new ArrayList<>();
        int n = 0;
        int dropped = 0;
        producer.beginTransaction();
        try {
          while (n < cfg.getChunkSize() && reader.hasNext()) {
            CsvReader.Row row = reader.next();
            n++;
            SourceHandler.Mapped mapped = s.handler().map(row, claimId, gen);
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
          complete = !reader.hasNext();
          committed += n;
          LedgerEntry entry = new LedgerEntry(claimId, s.name(), original, gen, committed,
              accepted, rejected, complete, cfg.getInstanceId(), System.currentTimeMillis());
          producer.send(new ProducerRecord<>(Topics.INGEST_LEDGER, claimId,
              ledgerSer.serialize(Topics.INGEST_LEDGER, entry)));
          producer.commitTransaction();
          ledger.put(entry);
          stats.transactions.incrementAndGet();
          stats.accepted.addAndGet(n - rejectLines.size() - dropped);
          stats.droppedByReset.addAndGet(dropped);
          stats.rejected.addAndGet(rejectLines.size());
        } catch (KafkaException e) {
          abortQuietly();
          throw e;
        }
        appendRejects(s, claimId, original, rejectLines);
      } while (!complete);
    } catch (ResetDuringFile e) {
      discard(s, claimed, original, "reset " + control.currentResetId() + " arrived mid-file");
      return;
    } catch (UncheckedIOException e) {
      throw e.getCause();
    }

    finish(s, claimed, original, ledger.get(claimId).orElseThrow(),
        System.currentTimeMillis() - started);
  }

  private void finish(Source s, Path claimed, String original, LedgerEntry entry, long ms)
      throws IOException {
    moveUnique(claimed, s.processed(), original);
    stats.filesCompleted.incrementAndGet();
    stats.lastFile.set(new IngestStats.FileReport(s.name(), original, entry.claimId(),
        entry.accepted(), entry.rejected(), ms, System.currentTimeMillis()));
    LOG.info("Ingested {}/{}: {} accepted, {} rejected in {} ms", s.name(), original,
        entry.accepted(), entry.rejected(), ms);
  }

  private void fail(Source s, Path claimed, String original, String reason) throws IOException {
    Path moved = moveUnique(claimed, s.failed(), original);
    Files.writeString(moved.resolveSibling(moved.getFileName() + ".error.txt"), reason + "\n");
    stats.filesFailed.incrementAndGet();
    LOG.warn("Failed {}/{}: {}", s.name(), original, reason);
  }

  private boolean keepsRows(Source s, long gen) {
    Set<String> k = surviving(gen);
    return k == null || (s.handler().perSpecies() && !k.isEmpty());
  }

  private int discard(Source s, Path file, String original, String reason) throws IOException {
    try {
      Path moved = moveUnique(file, s.discarded(), original);
      Files.writeString(moved.resolveSibling(moved.getFileName() + ".reason.txt"), reason + "\n");
      LOG.info("Discarded {}/{}: {}", s.name(), original, reason);
      return 1;
    } catch (NoSuchFileException e) {
      return 0; // claimed by another replica in the meantime
    }
  }

  private void appendRejects(Source s, String claimId, String original, List<String> lines)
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

  private void abortQuietly() {
    try {
      producer.abortTransaction();
    } catch (KafkaException e) {
      LOG.warn("Abort failed (will be fenced/aborted on restart)", e);
    }
  }

  // ---------------------------------------------------------------- helpers

  private boolean isInput(Source s, Path p) {
    return Files.isRegularFile(p) && p.getFileName().toString().endsWith(s.config().getFileSuffix());
  }

  private static long modifiedAt(Path p) {
    try {
      return Files.getLastModifiedTime(p).toMillis();
    } catch (IOException e) {
      return Long.MAX_VALUE; // vanished or unreadable: skip this round
    }
  }

  private static String originalName(Path claimed) {
    Matcher m = CLAIMED.matcher(claimed.getFileName().toString());
    return m.matches() ? m.group(3) : claimed.getFileName().toString();
  }

  private static List<Path> list(Path dir) throws IOException {
    List<Path> out = new ArrayList<>();
    try (DirectoryStream<Path> ds = Files.newDirectoryStream(dir)) {
      for (Path p : ds) {
        if (Files.isRegularFile(p)) {
          out.add(p);
        }
      }
    }
    return out;
  }

  private static Path moveUnique(Path file, Path dir, String name) throws IOException {
    // rename(2) silently replaces an existing target on Linux, so pick a free name first.
    Path target = dir.resolve(name);
    for (int i = 1; Files.exists(target); i++) {
      target = dir.resolve(name + "." + i);
    }
    return Files.move(file, target, StandardCopyOption.ATOMIC_MOVE);
  }
}
