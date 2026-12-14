package io.avian.ingest.inbox;

/**
 * A summary of one finished file: where it came from, how many rows were accepted and rejected, and
 * how long it took.
 */
public record FileReport(String source, String file, String claimId, long accepted,
    long rejected, long durationMs, long completedAtMs) {}
