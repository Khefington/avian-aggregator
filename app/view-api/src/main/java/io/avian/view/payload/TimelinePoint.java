package io.avian.view.payload;

/** Sightings and birds in one timeline step starting at {@code t}. */
public record TimelinePoint(long t, long sightings, long birds) {}
