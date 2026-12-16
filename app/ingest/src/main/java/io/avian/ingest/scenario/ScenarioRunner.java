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
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Plays a simulated birding scenario at a chosen rate, in one of two ways. KAFKA: straight into the
 * raw topics, one transaction every 100 ms. FILES: one file of each kind into the inbox every
 * second, through the normal file route, so its extra delay can be compared with KAFKA mode. Routes
 * and zones go straight to Kafka in both modes.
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
  private final SentMessages sent = new SentMessages();
  private final RunMeter meter;
  // sightings sent per second over 5 s, measured the way the view measures sightings processed
  private final RateWindow sentWindow = new RateWindow(5_000);

  // Run state: only changed by the runner's own thread (status() reads a separate copy).
  private ScheduledFuture<?> task;
  private ScenarioRun run;
  // the run that may still send; cleared by stop, so a step under way can't restart a stopped run
  private volatile String activeRunId;
  private volatile ScenarioStatus status = ScenarioStatus.idle(null, null);
  private volatile boolean stepping; // a step is sending, possibly just after the run was stopped

  /** @param linesHandled inbox file lines the ingest service has handled so far */
  public ScenarioRunner(IngestConfiguration cfg, FileIngester ingester, LongSupplier linesHandled) {
    this.ingester = ingester;
    H3Cells cells = new H3Cells(cfg.getH3Resolution());
    this.sender = new ScenarioKafkaSender(cfg, cells, sent);
    this.output = new ScenarioOutput(sender,
        new ScenarioFileWriter(Path.of(cfg.getInboxRoot()), sent));
    this.meter = RunMeter.forKafka(cfg, sent, linesHandled);
    this.oracle = new ScenarioOracle(cells);
    this.autoReset = new AutoResetter(cfg, oracle, output, sentFixes);
  }

  @Override
  public void start() {
    meter.start(() -> status.running() || stepping);
  }

  @Override
  public void stop() throws InterruptedException {
    stopRun("shutdown");
    exec.shutdown();
    exec.awaitTermination(10, TimeUnit.SECONDS);
    sender.close();
    autoReset.close();
    meter.close();
  }

  /** The rate and averages are worked out now, not at the last step, so they drop on a stall. */
  public ScenarioStatus status() {
    ScenarioStatus s = status;
    s = s.running() ? s.withSentPerSecond(Math.round(sentWindow.perSecond())) : s;
    long sendingMs = s.running() ? System.currentTimeMillis() - s.startedAtMs() : s.elapsedMs();
    return s.runId() == null ? s : s.withMessages(meter.current(sendingMs));
  }

  /** What the map must show once this run's records are all counted (see ScenarioOracle). */
  public Map<String, Object> expected() {
    return oracle.expected(autoReset.resetId(), autoReset.retain(), status.running());
  }

  /** GPS fixes sent by the current or last run. */
  public long sentFixes() {
    return sentFixes.get();
  }

  /** Sighting files (written by FILES mode or anyone) still waiting in the inbox. */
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
    meter.begin(run.startedAtMs());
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
    stepping = true;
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
    } finally {
      stepping = false;
    }
  }

  private void tick(ScenarioMode mode) throws IOException {
    ScenarioStatus s = status;
    if (!s.running() || !s.runId().equals(activeRunId)) {
      return;
    }
    long now = System.currentTimeMillis(); // the time of the simulated observations
    oracle.check(ingester.resetChain(), status.startedAtMs(), autoReset.resetId());
    if (autoReset.due(run.elapsedMs())) {
      autoReset.run(mode, s.runId(), now, autoReset.generation(ingester), run.generator());
    }
    // FILES mode: write nothing new until the ingest service has handled the Clear, so every file
    // written from here on is clearly "after" it.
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
        // Stopped while this step was sending: count what was sent, but stay stopped.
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
