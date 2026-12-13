package io.avian.ingest.inbox;

import io.avian.common.ControlFollower;
import io.avian.common.KafkaSettings;
import io.avian.common.TopicBootstrap;
import io.avian.common.model.ResetChain;
import io.avian.ingest.IngestConfiguration;
import io.dropwizard.lifecycle.Managed;
import java.io.IOException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.OutOfOrderSequenceException;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Turns files in the inbox into Kafka records, exactly once.
 *
 * <p>Per source, new files land in {@code {inboxRoot}/{subdirectory}/} (written as *.tmp, then
 * renamed). A replica <b>claims</b> one with an atomic rename into {@code processing/{instanceId}/}
 * (see {@link ClaimName}); only one replica can win. {@link FileProcessor} then <b>commits</b> it
 * chunk by chunk, each chunk in one transaction with its ledger record, so after a crash the file
 * <b>resumes</b> where the ledger says. Finished files go to {@code processed/}, unreadable ones to
 * {@code failed/}, rejected lines to {@code rejects/} ({@link InboxOutcomes}).
 *
 * <p>Every record carries the reset generation its file was claimed under. When a Clear arrives,
 * {@link InboxResetHandler} moves what was claimed or waiting before it to {@code discarded/} (or
 * keeps the rows of species the Clear retained) before anything new is claimed. The aggregator
 * independently drops stale generations, which covers the window before this ingester notices.
 */
public final class FileIngester implements Managed {
  private static final Logger LOG = LoggerFactory.getLogger(FileIngester.class);

  private final IngestConfiguration cfg;
  private final IngestStats stats;
  private final List<InboxSource> sources = new ArrayList<>();
  /** Input files seen waiting at the last scan, per source (inbox, not yet claimed). */
  private final Map<String, Integer> waiting = new ConcurrentHashMap<>();

  private IngestProducer producer;
  private ControlFollower control;
  private InboxResetHandler resets;
  private FileProcessor processor;
  private ScheduledExecutorService exec;
  private volatile boolean fatal;

  public FileIngester(IngestConfiguration cfg, IngestStats stats) {
    this.cfg = cfg;
    this.stats = stats;
    Path root = Path.of(cfg.getInboxRoot());
    for (SourceConfig sc : cfg.getSources()) {
      sources.add(InboxSource.of(sc, root, cfg.getInstanceId(), cfg.getH3Resolution()));
    }
  }

  /** Files waiting in each source's inbox at the last scan: the FILES-mode part of the backlog. */
  public Map<String, Integer> waitingFiles() {
    return Map.copyOf(waiting);
  }

  public boolean isHealthy() {
    return !fatal && producer != null;
  }

  public long handledResetId() {
    return resets == null ? 0 : resets.handledResetId();
  }

  /** Every reset this ingester has seen, in log order. */
  public ResetChain resetChain() {
    return control == null ? ResetChain.empty() : control.chain();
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
    for (InboxSource s : sources) {
      s.createDirectories();
    }
    producer = new IngestProducer(cfg);
    IngestLedger ledger = IngestLedger.load(kafka, kafka.startupTimeout());
    control = new ControlFollower(kafka, "ingest-" + cfg.getInstanceId()).start();
    control.awaitCaughtUp(kafka.startupTimeout());
    InboxOutcomes outcomes = new InboxOutcomes(stats);
    resets = new InboxResetHandler(cfg, sources, producer, ledger, control, outcomes);
    processor = new FileProcessor(cfg, stats, producer, ledger, control, resets, outcomes);

    exec = Executors.newSingleThreadScheduledExecutor(r -> new Thread(r, "file-ingester"));
    exec.scheduleWithFixedDelay(this::pollSafely, 0, cfg.getPollIntervalMs(),
        TimeUnit.MILLISECONDS);
    LOG.info("Ingester {} watching {} (reset generation {})", cfg.getInstanceId(),
        sources.stream().map(InboxSource::inbox).toList(), control.currentResetId());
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
      producer.close();
    }
  }

  private void pollSafely() {
    if (fatal) {
      return;
    }
    try {
      resets.handleIfNeeded();
      for (InboxSource s : sources) {
        for (Path claimed : InboxFiles.list(s.processing())) {
          processor.process(s, claimed); // resume anything claimed before a restart
        }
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

  private void claimNew(InboxSource s) throws IOException {
    long settledBefore = System.currentTimeMillis() - s.config().getMinFileAgeMs();
    List<Path> inputs = InboxFiles.list(s.inbox()).stream().filter(s::isInput).toList();
    waiting.put(s.config().getSubdirectory(), inputs.size());
    List<Path> candidates = inputs.stream()
        .filter(p -> InboxFiles.modifiedAt(p) <= settledBefore)
        .sorted().toList();
    for (Path file : candidates) {
      long handled = resets.handledResetId();
      if (control.currentResetId() != handled) {
        return; // a reset arrived mid-scan; handle it on the next poll before claiming more
      }
      Path target = s.processing().resolve(ClaimName.create(handled, file));
      try {
        Files.move(file, target, StandardCopyOption.ATOMIC_MOVE);
      } catch (NoSuchFileException e) {
        continue; // another replica claimed it first
      } catch (AtomicMoveNotSupportedException e) {
        throw new IllegalStateException("Inbox and processing dirs must be on one filesystem", e);
      }
      processor.process(s, target);
    }
  }
}
