package io.avian.view.payload;

/** The "are we keeping up?" numbers the page shows. backlog is null while Kafka can't be asked. */
public record Pipeline(long processedPerSecond, Long backlog, long sampledAtMs) {}
