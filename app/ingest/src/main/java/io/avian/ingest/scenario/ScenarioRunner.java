package io.avian.ingest.scenario;

import io.avian.common.geo.H3Cells;
import io.avian.common.metrics.RateWindow;
import io.avian.common.sim.ChecklistRow;
import io.avian.common.sim.SightingRow;
import io.avian.ingest.IngestConfiguration;
import io.avian.ingest.inbox.FileIngester;
import io.dropwizard.lifecycle.Managed;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Plays a simulated birding scenario at a chosen rate, in one of two ways:
 *
 * <ul>
 *   <li><b>KAFKA</b>: straight into the raw topics, one transaction every 100 ms, stamped with the
 *       current reset generation ({@link ScenarioKafkaSender}).
 *   <li><b>FILES</b>: one file per kind into the inbox every second, through the normal file path
 *       ({@link ScenarioFileWriter}), so its extra latency is visible next to KAFKA mode. Routes
 *       and zones, which the player publishes itself, go to Kafka directly in both modes.
 * </ul>
 *
 * <p>The rate is a token bucket driven by real elapsed time. If the machine can't keep up, the
 * achieved "sent per second" falls below the target instead of the runner silently queueing work.
 * Optionally the run Clears the map itself ({@link AutoResetter}), and {@link ScenarioOracle} keeps
 * what the map must show at the end.
 */
public final class ScenarioRunner implements Managed {
  private static final Logger LOG = LoggerFactory.getLogger(ScenarioRunner.class);

  private final FileIngester ingester;
  private final ScenarioKafkaSender sender;
  private final ScenarioOutput output;
  private final ScenarioOracle oracle;
  private final AutoResetter autoReset;
  private final ScheduledExecutorService exec =
      Executors.newSingleThreadScheduledExecutor(r -> new Thread(r, "scenario-runner"));
  private final AtomicLong sentFixes = new AtomicLong();
  /** Sent per second over 5 s: the same window the view uses for "processed per second". */
  private final RateWindow sentWindow = new RateWindow(5_000);

  // Run state: touched only on the runner thread, except the volatile snapshot used by status().
  private ScheduledFuture<?> task;
  private ScenarioRun run;
  /** The run ticks may publish for; cleared by stop so an in-flight tick can't revive a run. */
  private volatile String activeRunId;
  private volatile ScenarioStatus status = ScenarioStatus.idle(null, null);

  public ScenarioRunner(IngestConfiguration cfg, FileIngester ingester) {
    this.ingester = ingester;
    H3Cells cells = new H3Cells(cfg.getH3Resolution());
    this.sender = new ScenarioKafkaSender(cfg, cells);
    this.output = new ScenarioOutput(sender, new ScenarioFileWriter(Path.of(cfg.getInboxRoot())));
    this.oracle = new ScenarioOracle(cells);
    this.autoReset = new AutoResetter(cfg, oracle, output, sentFixes);
  }

  @Override
  public void start() {}

  @Override
  public void stop() throws InterruptedException {
    stopRun("shutdown");
    exec.shutdown();
    exec.awaitTermination(10, TimeUnit.SECONDS);
    sender.close();
    autoReset.close();
  }

  /** The sent rate is evaluated now, not at the last tick, so it decays when sending stalls. */
  public ScenarioStatus status() {
    ScenarioStatus s = status;
    return s.running() ? s.withSentPerSecond(Math.round(sentWindow.perSecond())) : s;
  }

  /** What the map must show once this run's data is all processed (see {@link ScenarioOracle}). */
  public Map<String, Object> expected() {
    return oracle.expected(autoReset.resetId(), autoReset.retain(), status.running());
  }

  /** GPS fixes sent by the current or last run. */
  public long sentFixes() {
    return sentFixes.get();
  }

  /** Sighting files written (by FILES mode or anyone) still waiting in the inbox. */
  public int inboxWaitingFiles() {
    return ingester.waitingFiles().getOrDefault("sightings", 0);
  }

  public synchronized ScenarioStatus startRun(StartRequest req) {
    if (status.running()) {
      throw new IllegalStateException("A scenario is already running; stop it first");
    }
    RunSettings settings = RunSettings.of(req);
    ScenarioMode mode = settings.mode();
    autoReset.configure(settings);
    sender.ensureStarted(); // routes and zones go straight to Kafka in both modes
    sentFixes.set(0);
    oracle.reset();
    sentWindow.reset();
    run = new ScenarioRun(settings);
    activeRunId = run.runId();
    status = ScenarioStatus.started(run.runId(), settings, run.startedAtMs(),
        mode == ScenarioMode.KAFKA ? ingester.currentResetId() : null, autoReset.view());
    long period = mode == ScenarioMode.KAFKA ? 100 : 1000;
    task = exec.scheduleAtFixedRate(() -> tickSafely(mode), period, period, TimeUnit.MILLISECONDS);
    LOG.info("Scenario {} started: {} at {} sightings/s{}{}", run.runId(), mode, settings.rate(),
        settings.durationSeconds() == null ? "" : " for " + settings.durationSeconds() + " s",
        settings.autoResetAtSeconds() == null ? "" : ", auto-reset at "
            + settings.autoResetAtSeconds() + " s keeping " + settings.retain());
    return status;
  }

  public synchronized ScenarioStatus stopRun(String reason) {
    activeRunId = null;
    if (task != null) {
      task.cancel(false);
      task = null;
    }
    if (status.running()) {
      LOG.info("Scenario {} stopped ({}): {} sightings sent", status.runId(), reason,
          status.sentSightings());
    }
    status = ScenarioStatus.idle(status, reason);
    return status;
  }

  private void tickSafely(ScenarioMode mode) {
    try {
      tick(mode);
    } catch (Exception e) {
      LOG.error("Scenario tick failed; stopping", e);
      ScenarioStatus s = status;
      if (!s.running()) {
        return;
      }
      status = s.withError("Scenario stopped by an error: " + e);
      stopRun("error");
    }
  }

  private void tick(ScenarioMode mode) throws IOException {
    ScenarioStatus s = status;
    if (!s.running() || !s.runId().equals(activeRunId)) {
      return;
    }
    long now = System.currentTimeMillis(); // observation timestamps in the generated data
    oracle.check(ingester.resetChain(), status.startedAtMs(), autoReset.resetId());
    if (autoReset.due(run.elapsedMs())) {
      autoReset.run(mode, s.runId(), now, autoReset.generation(ingester), run.generator());
    }
    // FILES mode: write nothing new until the ingester has handled the Clear, so every file
    // written from here on is unambiguously "after" it.
    if (autoReset.holdFiles(ingester.handledResetId())) {
      return;
    }
    ScenarioBatch batch = run.nextBatch(now);
    oracle.record(batch, autoReset.resetId() != null);

    long birds = batch.sightings().stream().mapToLong(SightingRow::count).sum();
    long minutes = batch.checklists().stream().mapToLong(ChecklistRow::durationMinutes).sum();
    long written = output.send(mode, s.runId(), batch, autoReset.generation(ingester));
    sentFixes.addAndGet(batch.fixes().size());

    sentWindow.add(batch.sightings().size());
    long lastSecond = Math.round(sentWindow.perSecond());
    long elapsed = run.elapsedMs();
    synchronized (this) {
      if (!s.runId().equals(activeRunId)) {
        // Stopped while this tick was sending: count what was sent, but stay stopped.
        status = ScenarioStatus.idle(s.plus(false, elapsed, batch, birds, minutes, 0, written,
            s.generation(), autoReset.view()), status.stoppedReason());
        return;
      }
      status = s.plus(true, elapsed, batch, birds, minutes, lastSecond, written,
          mode == ScenarioMode.KAFKA ? autoReset.generation(ingester) : null, autoReset.view());
    }
    if (s.durationSeconds() != null && elapsed >= s.durationSeconds() * 1000L) {
      stopRun("duration reached");
    }
  }
}
