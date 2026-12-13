package io.avian.view.payload;

/** What the browser shows. {@code backlog} is null while Kafka can't be asked. */
public record Pipeline(long processedPerSecond, Long backlog, long sampledAtMs) {}
