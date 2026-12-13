package io.avian.ingest.inbox;

/** Thrown inside a file loop when a reset makes the rest of the file obsolete. */
final class ResetDuringFile extends RuntimeException {
  ResetDuringFile() {
    super(null, null, false, false);
  }
}
