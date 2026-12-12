package io.avian.ingest;

import io.avian.common.ResetPublisher;
import io.avian.common.model.ResetMarker;
import io.avian.common.model.Fix;
import io.avian.common.sim.ExpectedCounts;
import io.avian.common.sim.TagModel;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import com.fasterxml.jackson.annotation.JsonInclude;
import io.avian.common.KafkaSettings;
import io.avian.common.Topics;
import io.avian.common.geo.H3Cells;
import io.avian.common.metrics.RateWindow;
import io.avian.common.metrics.TokenBucket;
import io.avian.common.model.Checklist;
import io.avian.common.model.RawEvent;
import io.avian.common.model.Sighting;
import io.avian.common.serde.JsonSerde;
import io.avian.common.sim.ScenarioCsv;
import io.avian.common.sim.ScenarioModel;
import io.dropwizard.lifecycle.Managed;
import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Locale;
import java.util.Properties;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Plays a simulated birding scenario at a chosen rate, in one of two ways:
 *
 * <ul>
 *   <li><b>KAFKA</b>: straight into the raw topics, one transaction every 100 ms, stamped with the
 *       current reset generation: the same exactly-once and Clear rules as file ingest. Latency is
 *       what Kafka and the aggregator add.
 *   <li><b>FILES</b>: one checklists file and one sightings file into the inbox every second. They
 *       go through the normal file path (settle time, claim, chunked transactions), so the extra
 *       latency and the per-second steps are visible next to KAFKA mode.
 * </ul>
 *
 * <p>The rate is a token bucket driven by real elapsed time. If the machine can't keep up, the
 * achieved "sent per second" falls below the target instead of the runner silently queueing work.
 *
 * <h2>Auto-reset</h2>
 *
 * <p>With {@code autoResetAtSeconds}, the runner Clears the map itself mid-run (optionally keeping
 * {@code retainSpecies}) and deliberately sends data that must <em>not</em> survive it:
 *
 * <ul>
 *   <li>KAFKA: a transaction left open across the reset (its records sit before the marker in the
 *       log but commit after it), and a batch stamped with the old generation sent after the reset
 *       ("late stragglers"). Both use the old generation.
 *   <li>FILES: a file pair written just before the reset, still unclaimed when it lands.
 * </ul>
 *
 * <p>It keeps the oracle as it sends: rows before the reset and rows after. What the map must show
 * at the end is "everything after, plus every row of a retained species", with observer effort
 * only from after ({@link #expected()}). The run's own data is the only data assumed: start from an
 * empty map, and a Clear by anyone else during the run marks the oracle invalid.
 */
public final class ScenarioRunner implements Managed {
  private static final Logger LOG = LoggerFactory.getLogger(ScenarioRunner.class);
  public static final int MAX_RATE = 50_000;

  public enum Mode { KAFKA, FILES }

  /**
   * @param autoResetAtSeconds Clear the map this many seconds into the run (null: never)
   * @param retainSpecies species that auto-reset keeps
   * @param stragglers how many old-generation sightings to inject around the auto-reset (KAFKA
   *     mode: half in a transaction left open across it, half sent after it); default 500
   */
  public record StartRequest(String mode, Integer rate, Integer durationSeconds, Long seed,
      Integer autoResetAtSeconds, List<String> retainSpecies, Integer stragglers,
      Integer fixesPerSecond, Integer tags) {
    public StartRequest(String mode, Integer rate, Integer durationSeconds, Long seed) {
      this(mode, rate, durationSeconds, seed, null, null, null, null, null);
    }
  }

  /** Auto-reset progress, shown alongside the run status. */
  @JsonInclude(JsonInclude.Include.NON_NULL)
  public record AutoReset(int atSeconds, List<String> retainSpecies, Long resetId,
      Long resetAtMs, long stragglersSent, long filesBeforeReset, boolean oracleValid,
      String note) {}

  @JsonInclude(JsonInclude.Include.NON_NULL)
  public record Status(boolean running, String runId, String mode, int targetRate,
      Integer durationSeconds, Long startedAtMs, long elapsedMs, long sentSightings,
      long sentBirds, long sentChecklists, long sentMinutes, long sentPerSecond,
      long filesWritten, Long generation, String lastError, String stoppedReason,
      AutoReset autoReset) {

    Status withAutoReset(AutoReset a) {
      return new Status(running, runId, mode, targetRate, durationSeconds, startedAtMs, elapsedMs,
          sentSightings, sentBirds, sentChecklists, sentMinutes, sentPerSecond, filesWritten,
          generation, lastError, stoppedReason, a);
    }
  }

  private final IngestConfiguration cfg;
  private final FileIngester ingester;
  private final H3Cells cells;
  private final Serializer<RawEvent> ser = JsonSerde.of(RawEvent.class).serializer();
  private final ScheduledExecutorService exec =
      Executors.newSingleThreadScheduledExecutor(r -> new Thread(r, "scenario-runner"));

  private KafkaProducer<String, byte[]> producer;
  private ScheduledFuture<?> task;

  // Run state: touched only on the runner thread, except the volatile snapshot used by status().
  private ScenarioModel model;
  private TagModel tagModel;
  private TokenBucket fixBucket;
  private final java.util.concurrent.atomic.AtomicLong sentFixes =
      new java.util.concurrent.atomic.AtomicLong();
  private final Deque<ScenarioModel.SightingRow> queued = new ArrayDeque<>();
  private String queuedChecklistId;
  /** Monotonic clock throughout: a wall-clock step back once stopped runs (see TokenBucket). */
  private TokenBucket bucket;
  private long startedNanos;
  /** Sent per second over 5 s: the same window the view uses for "processed per second". */
  private final RateWindow sentWindow = new RateWindow(5_000);
  // Oracle and auto-reset state (runner thread; expected() snapshots under the oracles' locks).
  private ExpectedCounts before;
  private ExpectedCounts after;
  private Integer autoResetAt;
  private Set<String> retain = Set.of();
  private int stragglers;
  private volatile Long autoResetId;
  private boolean waitingForIngester;
  private long stragglersSent;
  private long filesBeforeReset;
  private volatile boolean oracleValid = true;
  private String oracleNote;
  private ResetPublisher resetPublisher;

  /** The run ticks may publish for; cleared by stop so an in-flight tick can't revive a run. */
  private volatile String activeRunId;
  private volatile Status status = idle(null, null);

  public ScenarioRunner(IngestConfiguration cfg, FileIngester ingester) {
    this.cfg = cfg;
    this.ingester = ingester;
    this.cells = new H3Cells(cfg.getH3Resolution());
  }

  private static Status idle(Status last, String reason) {
    if (last == null) {
      return new Status(false, null, null, 0, null, null, 0, 0, 0, 0, 0, 0, 0, null, null, null,
          null);
    }
    return new Status(false, last.runId(), last.mode(), last.targetRate(), last.durationSeconds(),
        last.startedAtMs(), last.elapsedMs(), last.sentSightings(), last.sentBirds(),
        last.sentChecklists(), last.sentMinutes(), 0, last.filesWritten(), last.generation(),
        last.lastError(), reason, last.autoReset());
  }

  @Override
  public void start() {}

  @Override
  public void stop() throws InterruptedException {
    stopRun("shutdown");
    exec.shutdown();
    exec.awaitTermination(10, TimeUnit.SECONDS);
    if (producer != null) {
      producer.close(Duration.ofSeconds(10));
    }
    if (resetPublisher != null) {
      resetPublisher.close();
    }
  }

  /** The sent rate is evaluated now, not at the last tick, so it decays when sending stalls. */
  public Status status() {
    Status s = status;
    if (!s.running()) {
      return s;
    }
    return new Status(true, s.runId(), s.mode(), s.targetRate(), s.durationSeconds(),
        s.startedAtMs(), s.elapsedMs(), s.sentSightings(), s.sentBirds(), s.sentChecklists(),
        s.sentMinutes(), Math.round(sentWindow.perSecond()), s.filesWritten(), s.generation(),
        s.lastError(), s.stoppedReason(), s.autoReset());
  }

  /**
   * What the map must show once this run's data is all processed, if it started from an empty map:
   * every row sent after the auto-reset (or the whole run without one), plus every row of a
   * retained species sent before it. Observer effort only from after the reset.
   */
  public Map<String, Object> expected() {
    ExpectedCounts b = before;
    ExpectedCounts a = after;
    Map<String, Object> out = new LinkedHashMap<>();
    if (b == null) {
      out.put("valid", false);
      out.put("note", "no run yet");
      return out;
    }
    ExpectedCounts exp;
    if (autoResetId == null) {
      exp = ExpectedCounts.sum(cells, b);
    } else {
      exp = ExpectedCounts.sum(cells, a);
      exp.addSightingsOf(b, retain);
    }
    out.put("valid", oracleValid);
    out.put("note", oracleNote);
    out.put("running", status.running());
    out.put("autoResetId", autoResetId);
    out.put("retainSpecies", List.copyOf(new TreeSet<>(retain)));
    out.put("beforeReset", b.toDocument().get("totals"));
    out.put("afterReset", a == null ? null : a.toDocument().get("totals"));
    out.putAll(exp.toDocument());
    return out;
  }

  /** GPS fixes sent by the current or last run. */
  public long sentFixes() {
    return sentFixes.get();
  }

  /** Sighting files written (by FILES mode or anyone) still waiting in the inbox. */
  public int inboxWaitingFiles() {
    return ingester.waitingFiles().getOrDefault("sightings", 0);
  }

  public synchronized Status startRun(StartRequest req) {
    if (status.running()) {
      throw new IllegalStateException("A scenario is already running; stop it first");
    }
    Mode mode = Mode.valueOf((req.mode() == null ? "KAFKA" : req.mode()).toUpperCase(Locale.ROOT));
    int rate = req.rate() == null ? 1000 : req.rate();
    if (rate < 1 || rate > MAX_RATE) {
      throw new IllegalArgumentException("rate must be 1.." + MAX_RATE + " sightings/s");
    }
    Integer duration = req.durationSeconds();
    if (duration != null && (duration < 1 || duration > 24 * 3600)) {
      throw new IllegalArgumentException("durationSeconds must be 1..86400");
    }
    long seed = req.seed() == null ? System.nanoTime() : req.seed();
    Integer resetAt = req.autoResetAtSeconds();
    if (resetAt != null && (resetAt < 1 || (duration != null && resetAt >= duration))) {
      throw new IllegalArgumentException("autoResetAtSeconds must be >= 1 and before the end");
    }
    int strag = req.stragglers() == null ? 500 : req.stragglers();
    if (strag < 0 || strag > 100_000) {
      throw new IllegalArgumentException("stragglers must be 0..100000");
    }
    int fixRate = req.fixesPerSecond() == null ? 20 : req.fixesPerSecond();
    int tagCount = req.tags() == null ? 200 : req.tags();
    if (fixRate < 0 || fixRate > 5_000 || tagCount < 1 || tagCount > 10_000) {
      throw new IllegalArgumentException("fixesPerSecond must be 0..5000 and tags 1..10000");
    }
    if (resetAt != null && resetPublisher == null) {
      resetPublisher = new ResetPublisher(cfg.getKafka(), "scenario-" + cfg.getInstanceId());
    }
    if (mode == Mode.KAFKA && producer == null) {
      producer = new KafkaProducer<>(producerProps(cfg.getKafka()));
      producer.initTransactions();
    }
    model = new ScenarioModel(seed);
    tagModel = new TagModel(seed, tagCount);
    fixBucket = fixRate == 0 ? null : new TokenBucket(fixRate, fixRate);
    sentFixes.set(0);
    queued.clear();
    before = new ExpectedCounts(cells);
    after = new ExpectedCounts(cells);
    autoResetAt = resetAt;
    retain = req.retainSpecies() == null ? Set.of() : Set.copyOf(req.retainSpecies().stream()
        .filter(x -> x != null && !x.isBlank()).map(String::trim).toList());
    stragglers = strag;
    autoResetId = null;
    waitingForIngester = false;
    stragglersSent = 0;
    filesBeforeReset = 0;
    oracleValid = true;
    oracleNote = null;
    // A full second of burst: smooths scheduler jitter, and FILES mode ticks once per second.
    bucket = new TokenBucket(rate, rate);
    startedNanos = System.nanoTime();
    sentWindow.reset();
    long startedAtMs = System.currentTimeMillis(); // for display only
    String runId = Long.toString(startedAtMs, 36);
    activeRunId = runId;
    status = new Status(true, runId, mode.name(), rate, duration, startedAtMs, 0, 0, 0, 0, 0, 0, 0,
        mode == Mode.KAFKA ? ingester.currentResetId() : null, null, null, autoResetView());
    long period = mode == Mode.KAFKA ? 100 : 1000;
    task = exec.scheduleAtFixedRate(() -> tickSafely(mode), period, period, TimeUnit.MILLISECONDS);
    LOG.info("Scenario {} started: {} at {} sightings/s{}{}", runId, mode, rate,
        duration == null ? "" : " for " + duration + " s",
        resetAt == null ? "" : ", auto-reset at " + resetAt + " s keeping " + retain);
    return status;
  }

  public synchronized Status stopRun(String reason) {
    activeRunId = null;
    if (task != null) {
      task.cancel(false);
      task = null;
    }
    if (status.running()) {
      LOG.info("Scenario {} stopped ({}): {} sightings sent", status.runId(), reason,
          status.sentSightings());
    }
    status = idle(status, reason);
    return status;
  }

  // ------------------------------------------------------------------ ticks

  private void tickSafely(Mode mode) {
    try {
      tick(mode);
    } catch (Exception e) {
      LOG.error("Scenario tick failed; stopping", e);
      Status s = status;
      if (!s.running()) {
        return;
      }
      status = new Status(s.running(), s.runId(), s.mode(), s.targetRate(), s.durationSeconds(),
          s.startedAtMs(), s.elapsedMs(), s.sentSightings(), s.sentBirds(), s.sentChecklists(),
          s.sentMinutes(), s.sentPerSecond(), s.filesWritten(), s.generation(),
          "Scenario stopped by an error: " + e, null, s.autoReset());
      stopRun("error");
    }
  }

  private void tick(Mode mode) throws IOException {
    Status s = status;
    if (!s.running() || !s.runId().equals(activeRunId)) {
      return;
    }
    long now = System.currentTimeMillis(); // observation timestamps in the generated data
    long elapsedSoFar = (System.nanoTime() - startedNanos) / 1_000_000L;
    checkOracle();
    if (autoResetAt != null && autoResetId == null && elapsedSoFar >= autoResetAt * 1000L) {
      autoReset(mode, s.runId(), now);
    }
    if (waitingForIngester) {
      // FILES mode: write nothing new until the ingester has handled the Clear, so every file
      // written from here on is unambiguously "after" it.
      if (ingester.handledResetId() != autoResetId) {
        return;
      }
      waitingForIngester = false;
    }
    int n = bucket.take();
    Batch batch = generate(n, fixBucket == null ? 0 : fixBucket.take(), now);
    List<ScenarioModel.SightingRow> sightings = batch.sightings();
    List<String> sightingChecklist = batch.sightingChecklist();
    List<ScenarioModel.ChecklistRow> checklists = batch.checklists();
    record(autoResetId == null ? before : after, batch);

    long birds = sightings.stream().mapToLong(ScenarioModel.SightingRow::count).sum();
    long minutes = checklists.stream().mapToLong(ScenarioModel.ChecklistRow::durationMinutes).sum();
    long files = 0;
    if (mode == Mode.KAFKA) {
      sendToKafka(sightings, checklists, batch.fixes(), currentGeneration());
    } else if (!sightings.isEmpty() || !checklists.isEmpty() || !batch.fixes().isEmpty()) {
      writeFiles(s.runId(), sightings, sightingChecklist, checklists, batch.fixes());
      files = batch.fixes().isEmpty() ? 2 : 3;
    }
    sentFixes.addAndGet(batch.fixes().size());

    sentWindow.add(sightings.size());
    long lastSecond = Math.round(sentWindow.perSecond());
    long elapsed = (System.nanoTime() - startedNanos) / 1_000_000L;
    synchronized (this) {
      if (!s.runId().equals(activeRunId)) {
        // Stopped while this tick was sending: count what was sent, but stay stopped.
        status = idle(new Status(false, s.runId(), s.mode(), s.targetRate(), s.durationSeconds(),
            s.startedAtMs(), elapsed, s.sentSightings() + sightings.size(), s.sentBirds() + birds,
            s.sentChecklists() + checklists.size(), s.sentMinutes() + minutes, 0,
            s.filesWritten() + files, s.generation(), null, null, autoResetView()),
            status.stoppedReason());
        return;
      }
      status = new Status(true, s.runId(), s.mode(), s.targetRate(), s.durationSeconds(),
          s.startedAtMs(), elapsed, s.sentSightings() + sightings.size(), s.sentBirds() + birds,
          s.sentChecklists() + checklists.size(), s.sentMinutes() + minutes, lastSecond,
          s.filesWritten() + files, mode == Mode.KAFKA ? currentGeneration() : null, null,
          null, autoResetView());
    }
    if (s.durationSeconds() != null && elapsed >= s.durationSeconds() * 1000L) {
      stopRun("duration reached");
    }
  }

  // ------------------------------------------------------------------ auto-reset

  private record Batch(List<ScenarioModel.SightingRow> sightings, List<String> sightingChecklist,
      List<ScenarioModel.ChecklistRow> checklists, List<TagModel.FixRow> fixes) {}

  private Batch generate(int n, int nFixes, long now) {
    List<TagModel.FixRow> fixes = new ArrayList<>(nFixes);
    for (int i = 0; i < nFixes; i++) {
      fixes.add(tagModel.nextFix(now));
    }
    List<ScenarioModel.SightingRow> sightings = new ArrayList<>(n);
    List<String> sightingChecklist = new ArrayList<>(n);
    List<ScenarioModel.ChecklistRow> checklists = new ArrayList<>();
    while (sightings.size() < n) {
      if (queued.isEmpty()) {
        ScenarioModel.ChecklistRow c = model.nextChecklist(now);
        checklists.add(c);
        queued.addAll(c.sightings());
        queuedChecklistId = c.checklistId();
        continue;
      }
      sightings.add(queued.poll());
      sightingChecklist.add(queuedChecklistId);
    }
    return new Batch(sightings, sightingChecklist, checklists, fixes);
  }

  private static void record(ExpectedCounts oracle, Batch b) {
    b.checklists().forEach(oracle::addChecklist);
    b.sightings().forEach(oracle::addSighting);
    b.fixes().forEach(oracle::addFix);
  }

  /**
   * The generation to stamp: our own auto-reset's id as soon as it is published (this process's
   * control follower may take a moment to see it), otherwise whatever the ingester knows.
   */
  private long currentGeneration() {
    Long ours = autoResetId;
    if (ours != null && !ingester.knowsReset(ours)) {
      return ours;
    }
    return ingester.currentResetId();
  }

  /**
   * A Clear by anyone else requested during the run means the map no longer starts where the oracle
   * did. Judged by request time (the marker id), so a Clear made just before the run that this
   * process only notices after the start doesn't count.
   */
  private void checkOracle() {
    if (!oracleValid) {
      return;
    }
    Long ours = autoResetId;
    long startedAt = status.startedAtMs() == null ? Long.MAX_VALUE : status.startedAtMs();
    for (var m : ingester.resetChain().markers()) {
      if (m.resetId() >= startedAt && (ours == null || m.resetId() != ours)) {
        oracleValid = false;
        oracleNote = "another Clear (" + m.resetId() + ") was made during the run";
        LOG.warn("Scenario oracle invalid: {}", oracleNote);
        return;
      }
    }
  }

  private void autoReset(Mode mode, String runId, long now) throws IOException {
    long oldGen = currentGeneration();
    ResetMarker marker;
    if (mode == Mode.KAFKA) {
      int half = stragglers / 2;
      // 1) Open a transaction and push its records into the log, but don't commit yet: they sit
      //    before the reset marker in every partition and become visible only after it commits.
      Batch open = generate(half, Math.max(1, half / 10), now);
      record(before, open);
      producer.beginTransaction();
      try {
        sendRecords(open.sightings(), open.checklists(), open.fixes(), oldGen);
        producer.flush();
        marker = resetPublisher.reset(List.copyOf(retain));
        producer.commitTransaction();
      } catch (KafkaException e) {
        abortAndDropProducer();
        throw e;
      }
      // 2) Late stragglers: stamped with the old generation, sent after the reset committed.
      Batch late = generate(stragglers - half, Math.max(1, (stragglers - half) / 10), now);
      record(before, late);
      sendToKafka(late.sightings(), late.checklists(), late.fixes(), oldGen);
      sentFixes.addAndGet(open.fixes().size() + late.fixes().size());
      stragglersSent += open.sightings().size() + late.sightings().size();
    } else {
      // A file pair that lands just before the Clear: still unclaimed when the reset arrives.
      Batch last = generate(Math.max(1, stragglers), Math.max(1, stragglers / 10), now);
      record(before, last);
      writeFiles(runId, last.sightings(), last.sightingChecklist(), last.checklists(), last.fixes());
      sentFixes.addAndGet(last.fixes().size());
      filesBeforeReset += 2;
      marker = resetPublisher.reset(List.copyOf(retain));
      waitingForIngester = true;
    }
    autoResetId = marker.resetId();
    LOG.info("Scenario {}: auto-reset {} published, keeping {}; {} old-generation sightings "
        + "injected", runId, marker.resetId(), marker.retainSpecies(),
        mode == Mode.KAFKA ? stragglersSent : stragglers);
  }

  private AutoReset autoResetView() {
    if (autoResetAt == null) {
      return null;
    }
    return new AutoReset(autoResetAt, List.copyOf(new TreeSet<>(retain)), autoResetId,
        autoResetId, stragglersSent, filesBeforeReset, oracleValid, oracleNote);
  }

  private void abortAndDropProducer() {
    try {
      producer.abortTransaction();
    } catch (KafkaException ignored) {
      // fenced or broken: the next start creates a new producer
    }
    producer.close(Duration.ZERO);
    producer = null;
  }

  private void sendToKafka(List<ScenarioModel.SightingRow> sightings,
      List<ScenarioModel.ChecklistRow> checklists, List<TagModel.FixRow> fixes, long gen) {
    producer.beginTransaction();
    try {
      sendRecords(sightings, checklists, fixes, gen);
      producer.commitTransaction();
    } catch (KafkaException e) {
      abortAndDropProducer();
      throw e;
    }
  }

  private void sendRecords(List<ScenarioModel.SightingRow> sightings,
      List<ScenarioModel.ChecklistRow> checklists, List<TagModel.FixRow> fixes, long gen) {
    for (TagModel.FixRow f : fixes) {
      Fix fix = new Fix(f.tagId(), f.normalizedSpecies(), Double.parseDouble(f.lat()),
          Double.parseDouble(f.lon()), f.fixedAtMs());
      producer.send(new ProducerRecord<>(Topics.TRACKS_RAW, fix.tagId(),
          ser.serialize(Topics.TRACKS_RAW, RawEvent.of(fix, gen))));
    }
    {
      for (ScenarioModel.ChecklistRow c : checklists) {
        double lat = Double.parseDouble(c.lat());
        double lon = Double.parseDouble(c.lon());
        Checklist cl = new Checklist(c.checklistId(), c.observerId(), lat, lon, c.startedAtMs(),
            c.durationMinutes(), cells.cellOf(lat, lon));
        producer.send(new ProducerRecord<>(Topics.EFFORT_RAW, cl.key(),
            ser.serialize(Topics.EFFORT_RAW, RawEvent.of(cl, gen))));
      }
      for (ScenarioModel.SightingRow r : sightings) {
        double lat = Double.parseDouble(r.lat());
        double lon = Double.parseDouble(r.lon());
        Sighting s = new Sighting(r.sightingId(), r.normalizedSpecies(), lat, lon,
            r.observedAtMs(), r.count(), r.observerId(), cells.cellOf(lat, lon));
        producer.send(new ProducerRecord<>(Topics.RAW, s.key(),
            ser.serialize(Topics.RAW, RawEvent.of(s, gen))));
      }
    }
  }

  private void writeFiles(String runId, List<ScenarioModel.SightingRow> sightings,
      List<String> sightingChecklist, List<ScenarioModel.ChecklistRow> checklists,
      List<TagModel.FixRow> fixes) throws IOException {
    Path root = Path.of(cfg.getInboxRoot());
    String name = String.format(Locale.ROOT, "scenario-%s-%d", runId, System.currentTimeMillis());
    if (!fixes.isEmpty()) {
      write(root.resolve("telemetry"), name, ScenarioCsv.TELEMETRY_HEADER,
          fixes.stream().map(ScenarioCsv::fix).toList());
    }
    // Checklists first: effort is never behind the sightings it explains.
    write(root.resolve("checklists"), name, ScenarioCsv.CHECKLISTS_HEADER,
        checklists.stream().map(ScenarioCsv::checklist).toList());
    List<String> lines = new ArrayList<>(sightings.size());
    for (int i = 0; i < sightings.size(); i++) {
      lines.add(ScenarioCsv.sighting(sightings.get(i), sightingChecklist.get(i)));
    }
    write(root.resolve("sightings"), name, ScenarioCsv.SIGHTINGS_HEADER, lines);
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

  private Properties producerProps(KafkaSettings kafka) {
    Properties p = kafka.baseProperties();
    p.put(ProducerConfig.CLIENT_ID_CONFIG, "avian-scenario-" + cfg.getInstanceId());
    p.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "avian-scenario-" + cfg.getInstanceId());
    p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
    p.put(ProducerConfig.ACKS_CONFIG, "all");
    p.put(ProducerConfig.LINGER_MS_CONFIG, "10");
    p.put(ProducerConfig.BATCH_SIZE_CONFIG, String.valueOf(128 * 1024));
    p.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
    p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
    return kafka.withOverrides(p);
  }
}
