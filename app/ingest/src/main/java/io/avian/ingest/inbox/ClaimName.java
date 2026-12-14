package io.avian.ingest.inbox;

import java.nio.file.Path;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The name a file is given when an instance of the service takes it:
 * "{claimId}__g{generation}__{original name}". The claim id is how the ledger tracks the file's
 * progress; the generation is the one it was taken in.
 */
record ClaimName(String claimId, long gen, String original) {
  private static final Pattern CLAIMED = Pattern.compile("^([0-9a-f-]{36})__g(\\d+)__(.+)$");

  /** A new, unique name for taking this file in this generation. */
  static String create(long gen, Path file) {
    return UUID.randomUUID() + "__g" + gen + "__" + file.getFileName();
  }

  /** The parts of a taken file's name, or null if the name wasn't made by create. */
  static ClaimName parse(Path claimed) {
    Matcher m = CLAIMED.matcher(claimed.getFileName().toString());
    return m.matches() ? new ClaimName(m.group(1), Long.parseLong(m.group(2)), m.group(3)) : null;
  }

  /** The file's name before it was taken (the whole name, if it wasn't renamed). */
  static String originalName(Path claimed) {
    ClaimName c = parse(claimed);
    return c == null ? claimed.getFileName().toString() : c.original();
  }
}
