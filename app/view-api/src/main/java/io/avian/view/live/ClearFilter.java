package io.avian.view.live;

import io.avian.common.model.ResetChain;
import io.avian.common.model.ResetMarker;

/**
 * Decides which totals a view shows, using the committed Clears (read from avian.control) and the
 * generation each total was counted in. This is what makes a Clear show on every view at once: a
 * total from before a Clear is hidden the moment the Clear is committed, even if the aggregator
 * partition that owns it hasn't reached its clear marker yet.
 *
 * The rule, for a total counted in generation g:
 * - g is the current generation, or one this view hasn't heard of yet (a newer Clear the
 *   aggregator already applied): shown
 * - otherwise it is shown only if every Clear since g retained its species (ResetChain.accepts)
 *
 * @param chain the committed Clears, plus a Clear this view just published and hasn't read back
 * @param startGen the generation for totals written before generations were recorded
 */
record ClearFilter(ResetChain chain, long startGen) {

  /** The filter for these committed Clears plus one this view published, if not yet among them. */
  static ClearFilter of(ResetChain committed, ResetMarker published, long startGen) {
    boolean pending = published != null
        && committed.markers().stream().noneMatch(m -> m.resetId() == published.resetId());
    return new ClearFilter(pending ? committed.append(published) : committed, startGen);
  }

  /** The generation totals are counted in now: the latest Clear's id, 0 if none. */
  long current() {
    return chain.current();
  }

  /**
   * True if a total counted in this generation, for this species, should be shown.
   *
   * @param generation the total's generation, null if it was written before generations existed
   * @param species the total's species, null for totals that have none (effort, zones)
   */
  boolean shows(Long generation, String species) {
    long g = generation == null ? startGen : generation;
    if (g == chain.current() || !known(g)) {
      return true;
    }
    return chain.accepts(g, species);
  }

  private boolean known(long g) {
    return g == 0 || chain.markers().stream().anyMatch(m -> m.resetId() == g);
  }
}
