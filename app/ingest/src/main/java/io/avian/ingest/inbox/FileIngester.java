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
 * Turns inbox files into Kafka records, exactly once. A instance of the service takes a file by
 * renaming it, which only one copy can win. FileProcessor then sends it in batches, each with a
 * ledger note, so after a crash the file carries on where the ledger says. Finished files go to
 * processed/, unreadable ones to failed/, and rejected lines are listed in rejects/.
 */
public final class FileIngester implements Managed {
  private static final Logger LOG = LoggerFactory.getLogger(FileIngester.class);

  private final IngestConfiguration cfg;
  private final IngestStats stats;
  private final List<InboxSource> sources = new ArrayList<>();
  /** Files seen waiting in each inbox folder at the last look (not yet taken). */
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

  /** Files waiting in each inbox folder at the last look: the FILES-mode part of the backlog. */
  public Map<String, Integer> waitingFiles() {
    return Map.copyOf(waiting);
  }

  public boolean isHealthy() {
    return !fatal && producer != null;
  }

  public long handledResetId() {
    return resets == null ? 0 : resets.handledResetId();
  }

  /** Every Clear this service has seen, oldest first. */
  public ResetChain resetChain() {
    return control == null ? ResetChain.empty() : control.chain();
  }

  /** True once this service has seen this Clear. */
  public boolean knowsReset(long resetId) {
    return control != null
        && control.chain().markers().stream().anyMatch(m -> m.resetId() == resetId);
  }

  /** The latest Clear (0 if none): the generation new records are stamped with. */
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
          processor.process(s, claimed); // carry on with anything taken before a restart
        }
        claimNew(s);
      }
      stats.lastError.set(null);
    } catch (ProducerFencedException | OutOfOrderSequenceException | AuthorizationException e) {
      // Can't recover: another live instance is using our transaction name. Stop, so the health
      // check fails and Swarm restarts this instance.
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
        return; // a Clear arrived during the look: handle it first, before taking more files
      }
      Path target = s.processing().resolve(ClaimName.create(handled, file));
      try {
        Files.move(file, target, StandardCopyOption.ATOMIC_MOVE);
      } catch (NoSuchFileException e) {
        continue; // another instance took it first
      } catch (AtomicMoveNotSupportedException e) {
        throw new IllegalStateException("Inbox and processing dirs must be on one filesystem", e);
      }
      processor.process(s, target);
    }
  }
}
