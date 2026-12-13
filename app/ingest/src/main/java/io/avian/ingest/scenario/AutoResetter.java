package io.avian.ingest.scenario;

import io.avian.common.ResetPublisher;
import io.avian.common.model.ResetMarker;
import io.avian.ingest.IngestConfiguration;
import io.avian.ingest.inbox.FileIngester;
import java.io.IOException;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Clears the map in the middle of a run (optionally keeping some species) and deliberately sends
 * data that must <em>not</em> survive it:
 *
 * <ul>
 *   <li>KAFKA: a transaction left open across the reset (its records sit before the marker in the
 *       log but commit after it), and a batch stamped with the old generation sent after the reset
 *       ("late stragglers"). Both use the old generation.
 *   <li>FILES: a file pair written just before the reset, still unclaimed when it lands. The run
 *       then writes nothing new until the ingester has handled the Clear.
 * </ul>
 *
 * <p>Each of those batches also carries a zone, which must not survive either.
 */
final class AutoResetter {
  private static final Logger LOG = LoggerFactory.getLogger(ScenarioRunner.class);

  private final IngestConfiguration cfg;
  private final ScenarioOracle oracle;
  private final ScenarioOutput output;
  private final AtomicLong sentFixes;
  private ResetPublisher publisher;

  private Integer atSeconds;
  private Set<String> retain = Set.of();
  private int stragglers;
  private volatile Long resetId;
  private boolean waitingForIngester;
  private long stragglersSent;
  private long filesBeforeReset;

  AutoResetter(IngestConfiguration cfg, ScenarioOracle oracle, ScenarioOutput output,
      AtomicLong sentFixes) {
    this.cfg = cfg;
    this.oracle = oracle;
    this.output = output;
    this.sentFixes = sentFixes;
  }

  /** Sets up a new run: no auto-reset when {@code atSeconds} is null. */
  void configure(RunSettings run) {
    if (run.autoResetAtSeconds() != null && publisher == null) {
      publisher = new ResetPublisher(cfg.getKafka(), "scenario-" + cfg.getInstanceId());
    }
    atSeconds = run.autoResetAtSeconds();
    retain = run.retain();
    stragglers = run.stragglers();
    resetId = null;
    waitingForIngester = false;
    stragglersSent = 0;
    filesBeforeReset = 0;
  }

  /** The published auto-reset's id, or null before it (or without one). */
  Long resetId() {
    return resetId;
  }

  Set<String> retain() {
    return retain;
  }

  /**
   * The generation to stamp: our own auto-reset's id as soon as it is published (this process's
   * control follower may take a moment to see it), otherwise whatever the ingester knows.
   */
  long generation(FileIngester ingester) {
    Long ours = resetId;
    if (ours != null && !ingester.knowsReset(ours)) {
      return ours;
    }
    return ingester.currentResetId();
  }

  boolean due(long elapsedMs) {
    return atSeconds != null && resetId == null && elapsedMs >= atSeconds * 1000L;
  }

  /** FILES mode: true while the ingester hasn't handled our Clear yet (write nothing new). */
  boolean holdFiles(long ingesterHandledResetId) {
    if (waitingForIngester && ingesterHandledResetId != resetId) {
      return true;
    }
    waitingForIngester = false;
    return false;
  }

  void run(ScenarioMode mode, String runId, long now, long oldGen, ScenarioGenerator gen)
      throws IOException {
    ResetMarker marker;
    if (mode == ScenarioMode.KAFKA) {
      int half = stragglers / 2;
      // 1) Open a transaction and push its records into the log, but don't commit yet: they sit
      //    before the reset marker in every partition and become visible only after it commits.
      ScenarioBatch open = gen.generate(half, Math.max(1, half / 10), now)
          .withZone(gen.extraZone(now));
      oracle.record(open, false);
      marker = output.kafka().sendAcrossReset(open, oldGen,
          () -> publisher.reset(List.copyOf(retain)));
      // 2) Late stragglers: stamped with the old generation, sent after the reset committed.
      ScenarioBatch late = gen.generate(stragglers - half, Math.max(1, (stragglers - half) / 10),
          now).withZone(gen.extraZone(now));
      oracle.record(late, false);
      output.kafka().send(late, oldGen);
      sentFixes.addAndGet(open.fixes().size() + late.fixes().size());
      stragglersSent += open.sightings().size() + late.sightings().size();
    } else {
      // A file pair that lands just before the Clear: still unclaimed when the reset arrives.
      ScenarioBatch last = gen.generate(Math.max(1, stragglers), Math.max(1, stragglers / 10), now)
          .withZone(gen.extraZone(now));
      oracle.record(last, false);
      output.send(ScenarioMode.FILES, runId, last, oldGen);
      sentFixes.addAndGet(last.fixes().size());
      filesBeforeReset += 2;
      marker = publisher.reset(List.copyOf(retain));
      waitingForIngester = true;
    }
    resetId = marker.resetId();
    // Every bird's current route and the flyways again, in the new generation: a Clear removed
    // them (or, for kept species, the same route arrives again and changes nothing).
    ScenarioBatch again = gen.republish(now);
    oracle.record(again, true);
    output.send(mode, runId, again, marker.resetId());
    LOG.info("Scenario {}: auto-reset {} published, keeping {}; {} old-generation sightings "
        + "injected", runId, marker.resetId(), marker.retainSpecies(),
        mode == ScenarioMode.KAFKA ? stragglersSent : stragglers);
  }

  /** Progress for the status, or null when the run has no auto-reset. */
  AutoResetStatus view() {
    if (atSeconds == null) {
      return null;
    }
    return new AutoResetStatus(atSeconds, List.copyOf(new TreeSet<>(retain)), resetId, resetId,
        stragglersSent, filesBeforeReset, oracle.valid(), oracle.note());
  }

  void close() {
    if (publisher != null) {
      publisher.close();
    }
  }
}
