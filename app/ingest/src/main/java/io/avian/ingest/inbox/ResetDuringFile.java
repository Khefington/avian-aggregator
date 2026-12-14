package io.avian.ingest.inbox;

/** Raised while a file is being read, when a Clear makes the rest of the file out of date. */
final class ResetDuringFile extends RuntimeException {
  ResetDuringFile() {
    super(null, null, false, false);
  }
}
