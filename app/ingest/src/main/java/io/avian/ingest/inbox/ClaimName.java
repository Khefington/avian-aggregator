package io.avian.ingest.inbox;

import java.nio.file.Path;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The name a file gets when a replica claims it: {@code {claimId}__g{resetGen}__{original}}. The
 * claim id keys the file's progress in the ledger; the generation is the Clear it was claimed under.
 */
record ClaimName(String claimId, long gen, String original) {
  private static final Pattern CLAIMED = Pattern.compile("^([0-9a-f-]{36})__g(\\d+)__(.+)$");

  /** A new, unique claim name for {@code file} under generation {@code gen}. */
  static String create(long gen, Path file) {
    return UUID.randomUUID() + "__g" + gen + "__" + file.getFileName();
  }

  /** The parsed name, or null if the file in processing/ wasn't named by a claim. */
  static ClaimName parse(Path claimed) {
    Matcher m = CLAIMED.matcher(claimed.getFileName().toString());
    return m.matches() ? new ClaimName(m.group(1), Long.parseLong(m.group(2)), m.group(3)) : null;
  }

  /** The file's name before it was claimed (the whole name if it isn't a claim name). */
  static String originalName(Path claimed) {
    ClaimName c = parse(claimed);
    return c == null ? claimed.getFileName().toString() : c.original();
  }
}
