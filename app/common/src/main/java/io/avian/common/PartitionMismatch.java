package io.avian.common;

/** Thrown (and not retried) when existing topics don't have the configured partition count. */
public final class PartitionMismatch extends IllegalStateException {
  PartitionMismatch(String message) {
    super(message);
  }
}

