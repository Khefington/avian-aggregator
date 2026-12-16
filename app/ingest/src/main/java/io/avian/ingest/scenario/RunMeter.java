package io.avian.ingest.scenario;

import io.avian.common.ConsumerLag;
import io.avian.common.Topics;
import io.avian.ingest.IngestConfiguration;
import java.util.Properties;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Measures how many messages a scenario run sent and how many the aggregators processed, and how
 * fast (see RunThroughput).
 *
 * Processed is not counted from Kafka offsets: each transaction also leaves transaction markers in
 * the offsets (about 120 a second at the player's 10 transactions a second), which would add about
 * 1% at 15,000 messages a second and 12% at 1,000. Instead, every 250 ms it reads the aggregators'
 * backlog (consumer lag) and works out processed = sent - still waiting. Once sending has stopped,
 * the backlog is 0 and no inbox file lines are left, everything sent has been processed exactly
 * once, so the final count is exact, and the time it was first seen is when processing finished.
 * That time is right to about half a second: the 250 ms reading plus the aggregators' 500 ms
 * commit, since a result only counts once it is committed.
 */
final class RunMeter implements AutoCloseable {
  static final long SAMPLE_MS = 250;
  private static final Logger LOG = LoggerFactory.getLogger(RunMeter.class);

  private final SentMessages sent;
  private final LongSupplier linesHandled;
  private final Supplier<Long> backlog;
  private final AutoCloseable onClose;
  private ScheduledExecutorService exec;

  private RunBaseline base;
  private long processed;
  private long processedAtMs;
  private Long caughtUpAtMs;
  private Long quietSinceMs; // the first of the readings that found nothing left to process
  private long quietSent;

  /**
   * @param linesHandled inbox file lines the ingest service has handled so far
   * @param backlog reads the aggregators' backlog in Kafka, null if Kafka didn't answer
   */
  RunMeter(SentMessages sent, LongSupplier linesHandled, Supplier<Long> backlog,
      AutoCloseable onClose) {
    this.sent = sent;
    this.linesHandled = linesHandled;
    this.backlog = backlog;
    this.onClose = onClose;
  }

  /** A meter that reads the backlog of the aggregators' consumer group on the four input topics. */
  static RunMeter forKafka(IngestConfiguration cfg, SentMessages sent, LongSupplier linesHandled) {
    Properties p = cfg.getKafka().withOverrides(cfg.getKafka().baseProperties());
    p.put(AdminClientConfig.CLIENT_ID_CONFIG, "avian-ingest-run-meter-" + cfg.getInstanceId());
    p.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "5000");
    Admin admin = Admin.create(p);
    return new RunMeter(sent, linesHandled, () -> ConsumerLag.of(admin, cfg.getAggregatorGroupId(),
        Topics.RESETTABLE_INPUTS, cfg.getKafka().getPartitions()), admin);
  }

  /** Starts the 250 ms readings. sending says whether the run may still send anything. */
  void start(BooleanSupplier sending) {
    exec = Executors.newSingleThreadScheduledExecutor(r -> new Thread(r, "scenario-run-meter"));
    exec.scheduleWithFixedDelay(() -> sampleSafely(sending), SAMPLE_MS, SAMPLE_MS,
        TimeUnit.MILLISECONDS);
  }

  /** Called as a run starts: what is already sent and waiting doesn't belong to it. */
  void begin(long startedAtMs) {
    Long waiting = backlog.get();
    synchronized (this) {
      base = new RunBaseline(startedAtMs, sent.total(), sent.inFiles(), linesHandled.getAsLong(),
          waiting == null ? 0 : waiting);
      processed = 0;
      processedAtMs = startedAtMs;
      caughtUpAtMs = null;
      quietSinceMs = null;
    }
  }

  private void sampleSafely(BooleanSupplier sending) {
    try {
      if (!measuring()) {
        return;
      }
      // read before the backlog, so a batch committed after this point shows up as sent next time
      boolean stillSending = sending.getAsBoolean();
      observe(System.currentTimeMillis(), backlog.get(), stillSending);
    } catch (RuntimeException e) {
      LOG.warn("Run meter reading failed", e);
    }
  }

  private synchronized boolean measuring() {
    return base != null && caughtUpAtMs == null;
  }

  /** One backlog reading. Processing is finished after two quiet readings in a row. */
  synchronized void observe(long atMs, Long waiting, boolean sending) {
    if (base == null || caughtUpAtMs != null || waiting == null) {
      return;
    }
    long total = sent.total() - base.sent() + base.backlog();
    long inFiles = waitingInFiles();
    processed = Math.max(processed, Math.min(total, Math.max(0, total - waiting - inFiles)));
    processedAtMs = atMs;
    if (sending || waiting != 0 || inFiles != 0) {
      quietSinceMs = null;
      return;
    }
    if (quietSinceMs != null && quietSent == sent.total()) {
      caughtUpAtMs = quietSinceMs;
      processed = total;
    } else {
      quietSinceMs = atMs;
      quietSent = sent.total();
    }
  }

  /**
   * The run's averages now, or null before the first run.
   *
   * @param sendingMs how long the run has been (or was) sending
   */
  synchronized RunThroughput current(long sendingMs) {
    if (base == null) {
      return null;
    }
    long sentNow = sent.total() - base.sent();
    long ms = (caughtUpAtMs != null ? caughtUpAtMs : processedAtMs) - base.startedAtMs();
    return new RunThroughput(sentNow, processed, base.backlog(),
        RunThroughput.perSecond(sentNow, sendingMs), RunThroughput.perSecond(processed, ms), ms,
        caughtUpAtMs != null);
  }

  // inbox file lines the run wrote that the ingest service hasn't handled yet
  private long waitingInFiles() {
    long written = sent.inFiles() - base.inFiles();
    long handled = linesHandled.getAsLong() - base.linesHandled();
    return Math.max(0, written - handled);
  }

  @Override
  public void close() {
    if (exec != null) {
      exec.shutdownNow();
    }
    try {
      onClose.close();
    } catch (Exception e) {
      LOG.debug("Closing the run meter's Kafka connection failed", e);
    }
  }
}
