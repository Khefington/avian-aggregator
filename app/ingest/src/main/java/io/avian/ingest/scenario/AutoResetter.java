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
 * Clears the map in the middle of a run (optionally keeping some species), and on purpose sends
 * records that must NOT survive the Clear, to prove they don't:
 *
 * - KAFKA mode: a transaction kept open across the Clear (its records sit before the Clear marker
 *   but are only committed after it), and a batch from the old generation sent after the Clear
 *   ("late stragglers").
 * - FILES mode: a pair of files written just before the Clear, not yet taken when it arrives. The
 *   run then writes nothing new until the ingest service has handled the Clear.
 *
 * Each of those batches also carries a zone, which must not survive either.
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

  /** Sets up a new run. There is no automatic Clear when atSeconds is null. */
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

  /** The automatic Clear's id once it has been sent, otherwise null. */
  Long resetId() {
    return resetId;
  }

  Set<String> retain() {
    return retain;
  }

  /**
   * The generation to stamp records with: our own Clear's id as soon as it is sent (this program
   * may take a moment to notice it), otherwise whatever the ingest service knows.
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

  /**
   * FILES mode: true while the ingest service hasn't handled our Clear yet, so nothing new should
   * be written.
   */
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
      // 1) Open a transaction and send its records, but don't commit yet: they sit before the Clear
      // marker in every partition and only become visible after the Clear is committed.
      ScenarioBatch open = gen.generate(half, Math.max(1, half / 10), now)
          .withZone(gen.extraZone(now));
      oracle.record(open, false);
      marker = output.kafka().sendAcrossReset(open, oldGen,
          () -> publisher.reset(List.copyOf(retain)));
      // 2) Late stragglers: stamped with the old generation, sent after the Clear was committed.
      ScenarioBatch late = gen.generate(stragglers - half, Math.max(1, (stragglers - half) / 10),
          now).withZone(gen.extraZone(now));
      oracle.record(late, false);
      output.kafka().send(late, oldGen);
      sentFixes.addAndGet(open.fixes().size() + late.fixes().size());
      stragglersSent += open.sightings().size() + late.sightings().size();
    } else {
      // A pair of files that arrives just before the Clear: still not taken when the Clear arrives.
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
    // Every bird's current route and the flyways again, in the new generation: the Clear removed
    // them (for retained species, the same route arrives again and changes nothing).
    ScenarioBatch again = gen.republish(now);
    oracle.record(again, true);
    output.send(mode, runId, again, marker.resetId());
    LOG.info("Scenario {}: auto-reset {} published, keeping {}; {} old-generation sightings "
        + "injected", runId, marker.resetId(), marker.retainSpecies(),
        mode == ScenarioMode.KAFKA ? stragglersSent : stragglers);
  }

  /** Progress for the status, or null when the run has no automatic Clear. */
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
