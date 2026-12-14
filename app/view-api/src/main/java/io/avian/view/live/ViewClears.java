package io.avian.view.live;

import io.avian.common.model.ResetChain;
import io.avian.common.model.ResetMarker;
import java.util.List;
import java.util.function.Supplier;

/**
 * The Clears a view knows about: the committed ones it reads from avian.control, plus one it has
 * just published and not yet read back. Keeps the ClearFilter that decides which totals to show.
 */
final class ViewClears {
  private final Supplier<ResetChain> committed;
  private volatile ResetMarker published;
  private volatile ClearFilter filter;

  /**
   * @param committed the committed Clears, as the view's ControlFollower currently has them
   * @param startGen the generation current when the view started (see ClearFilter)
   */
  ViewClears(Supplier<ResetChain> committed, long startGen) {
    this.committed = committed;
    this.filter = ClearFilter.of(committed.get(), null, startGen);
  }

  /** Remembers a Clear this view just published, so it applies before it is read back. */
  void published(ResetMarker clear) {
    published = clear;
  }

  /** The filter for the Clears known now; only rebuilt when they have changed. */
  ClearFilter filter() {
    ClearFilter f = filter;
    ClearFilter next = ClearFilter.of(committed.get(), published, f.startGen());
    if (next.current() == f.current()
        && next.chain().markers().size() == f.chain().markers().size()) {
      return f;
    }
    filter = next;
    return next;
  }

  /** The latest Clear, or null if there has never been one. */
  ResetMarker latest() {
    List<ResetMarker> m = filter().chain().markers();
    return m.isEmpty() ? null : m.get(m.size() - 1);
  }
}
