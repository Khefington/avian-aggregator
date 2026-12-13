package io.avian.view.payload;

import io.avian.common.model.CellCount;
import io.avian.common.model.EffortCount;
import io.avian.common.model.Track;
import io.avian.common.model.Zone;
import java.util.List;

/** Keys that changed since the last broadcast, as absolute values (type "diff"). */
public record Diff(String type, long seq, long generatedAtMs, ResetStatus reset, Totals totals,
    List<CellCount> upserts, List<String> deletes, List<EffortCount> effortUpserts,
    List<String> effortDeletes, List<Track> trackUpserts, List<String> trackDeletes,
    List<Zone> zoneUpserts, List<String> zoneDeletes) {}
