package io.avian.view.payload;

/** Sightings and birds in one step of the timeline, starting at time t. */
public record TimelinePoint(long t, long sightings, long birds) {}
