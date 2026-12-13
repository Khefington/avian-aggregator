package io.avian.ingest.inbox;

public record FileReport(String source, String file, String claimId, long accepted,
    long rejected, long durationMs, long completedAtMs) {}
