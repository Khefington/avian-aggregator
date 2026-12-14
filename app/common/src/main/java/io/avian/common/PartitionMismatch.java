package io.avian.common;

/**
 * The error raised when existing topics have a different number of partitions than configured.
 * Retrying can't fix it, so services stop.
 */
public final class PartitionMismatch extends IllegalStateException {
  PartitionMismatch(String message) {
    super(message);
  }
}

