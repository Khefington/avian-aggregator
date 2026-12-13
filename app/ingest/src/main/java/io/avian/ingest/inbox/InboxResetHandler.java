package io.avian.ingest.inbox;

import io.avian.common.ControlFollower;
import io.avian.common.model.LedgerEntry;
import io.avian.ingest.IngestConfiguration;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.List;
import java.util.Set;
import org.apache.kafka.common.KafkaException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * What a Clear does to the inbox. Files claimed or waiting from before it are discarded, except
 * per-species files whose species every Clear since kept: those finish under their old generation
 * with only the kept rows (see {@link io.avian.common.model.ResetChain#survivingSince}).
 */
final class InboxResetHandler {
  private static final Logger LOG = LoggerFactory.getLogger(FileIngester.class);
  private static final String RESET_HANDLED_PREFIX = "__reset_handled__|";

  private final IngestConfiguration cfg;
  private final List<InboxSource> sources;
  private final IngestProducer producer;
  private final IngestLedger ledger;
  private final ControlFollower control;
  private final InboxOutcomes outcomes;
  private volatile long handledResetId;

  InboxResetHandler(IngestConfiguration cfg, List<InboxSource> sources, IngestProducer producer,
      IngestLedger ledger, ControlFollower control, InboxOutcomes outcomes) {
    this.cfg = cfg;
    this.sources = sources;
    this.producer = producer;
    this.ledger = ledger;
    this.control = control;
    this.outcomes = outcomes;
    this.handledResetId = ledger.get(RESET_HANDLED_PREFIX + cfg.getInstanceId())
        .map(LedgerEntry::resetGen).orElse(0L);
  }

  /** The last Clear this instance finished handling (0 if none). */
  long handledResetId() {
    return handledResetId;
  }

  /** Species whose rows still count for data stamped {@code gen}: null = all, empty = none. */
  Set<String> surviving(long gen) {
    return control.chain().survivingSince(gen);
  }

  /** True if a file of this source claimed under {@code gen} still has rows that count. */
  boolean keepsRows(InboxSource s, long gen) {
    Set<String> k = surviving(gen);
    return k == null || (s.handler().perSpecies() && !k.isEmpty());
  }

  void handleIfNeeded() throws IOException {
    long current = control.currentResetId();
    if (current == handledResetId) {
      return;
    }
    // Files that landed before the Clear was requested were "sent in" before it. Using the request
    // time (the marker id), not when this process noticed, keeps files written while the reset was
    // still propagating. min() guards against a requester whose clock runs ahead of this node.
    long cutoff = Math.min(current, control.observedAtLocalMs());
    Set<String> keep = surviving(handledResetId);
    int[] counts = new int[2]; // discarded, kept
    for (InboxSource s : sources) {
      handleClaimed(s, current, counts);
      handleWaiting(s, current, cutoff, keep, counts);
    }
    // Record that this instance handled the reset, so a restart doesn't purge newer files.
    LedgerEntry marker = new LedgerEntry(RESET_HANDLED_PREFIX + cfg.getInstanceId(), "", "",
        current, 0, 0, 0, true, cfg.getInstanceId(), System.currentTimeMillis());
    producer.beginTransaction();
    try {
      producer.sendLedger(marker);
      producer.commitTransaction();
    } catch (KafkaException e) {
      producer.abortQuietly();
      throw e;
    }
    ledger.put(marker);
    handledResetId = current;
    LOG.info("Handled reset {}: discarded {} file(s) received before it, kept {} for retained "
        + "species {}", current, counts[0], counts[1], control.latest().retainSpecies());
  }

  private void handleClaimed(InboxSource s, long current, int[] counts) throws IOException {
    for (Path claimed : InboxFiles.list(s.processing())) {
      ClaimName c = ClaimName.parse(claimed);
      long gen = c == null ? -1 : c.gen();
      Set<String> k = gen < 0 ? Set.of() : surviving(gen);
      if (s.handler().perSpecies() && k != null && !k.isEmpty()) {
        counts[1]++; // finished later under its old generation, retained species only
      } else {
        counts[0] += outcomes.discard(s, claimed, ClaimName.originalName(claimed),
            "claimed before reset " + current);
      }
    }
  }

  private void handleWaiting(InboxSource s, long current, long cutoff, Set<String> keep,
      int[] counts) throws IOException {
    boolean partial = s.handler().perSpecies() && keep != null && !keep.isEmpty();
    for (Path waiting : InboxFiles.list(s.inbox())) {
      if (!s.isInput(waiting) || Files.getLastModifiedTime(waiting).toMillis() > cutoff) {
        continue;
      }
      if (partial) {
        // Claim it under the generation it arrived in; its retained rows still count.
        Path target = s.processing().resolve(ClaimName.create(handledResetId, waiting));
        try {
          Files.move(waiting, target, StandardCopyOption.ATOMIC_MOVE);
          counts[1]++;
        } catch (NoSuchFileException e) {
          // another replica took it
        }
      } else {
        counts[0] += outcomes.discard(s, waiting, waiting.getFileName().toString(),
            "arrived before reset " + current);
      }
    }
  }
}
