package io.avian.view.payload;

import io.avian.common.model.CellCount;
import io.avian.common.model.EffortCount;
import io.avian.common.model.Track;
import io.avian.common.model.Zone;
import java.util.Collection;

/** The whole live map, sent first on every stream and after a Clear (type "snapshot"). */
public record Snapshot(String type, long seq, long generatedAtMs, boolean caughtUp,
    ResetStatus reset, Totals totals, Collection<CellCount> cells,
    Collection<EffortCount> effort, Collection<Track> tracks, Collection<Zone> zones) {}
