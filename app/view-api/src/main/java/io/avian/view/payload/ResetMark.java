package io.avian.view.payload;

/** A Clear on the timeline: its id and when it was requested. */
public record ResetMark(long resetId, long atMs) {}
