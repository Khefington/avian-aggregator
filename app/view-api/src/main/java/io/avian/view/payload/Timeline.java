package io.avian.view.payload;

import java.util.List;

/**
 * Activity between fromMs and toMs. With "fit", fromMs is moved up to just before the first
 * activity or Clear in the range; the range asked for is kept in requestedFromMs.
 */
public record Timeline(long fromMs, long toMs, long stepMs, Long earliestMs,
    List<TimelinePoint> points, List<ResetMark> resets, boolean caughtUp,
    long requestedFromMs) {}
