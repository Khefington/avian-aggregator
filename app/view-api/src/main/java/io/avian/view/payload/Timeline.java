package io.avian.view.payload;

import java.util.List;

/**
 * Activity across [fromMs, toMs]. With {@code fit}, fromMs is moved up to just before the first
 * activity or Clear inside the requested range, which is kept in {@code requestedFromMs}.
 */
public record Timeline(long fromMs, long toMs, long stepMs, Long earliestMs,
    List<TimelinePoint> points, List<ResetMark> resets, boolean caughtUp,
    long requestedFromMs) {}
