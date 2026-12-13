package io.avian.ingest.inbox;

import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;

/** File-system helpers for the inbox directories. */
final class InboxFiles {

  private InboxFiles() {}

  /** Regular files directly in {@code dir}. */
  static List<Path> list(Path dir) throws IOException {
    List<Path> out = new ArrayList<>();
    try (DirectoryStream<Path> ds = Files.newDirectoryStream(dir)) {
      for (Path p : ds) {
        if (Files.isRegularFile(p)) {
          out.add(p);
        }
      }
    }
    return out;
  }

  static long modifiedAt(Path p) {
    try {
      return Files.getLastModifiedTime(p).toMillis();
    } catch (IOException e) {
      return Long.MAX_VALUE; // vanished or unreadable: skip this round
    }
  }

  /** Atomically moves {@code file} into {@code dir} as {@code name}, or name.1, name.2, ... */
  static Path moveUnique(Path file, Path dir, String name) throws IOException {
    // rename(2) silently replaces an existing target on Linux, so pick a free name first.
    Path target = dir.resolve(name);
    for (int i = 1; Files.exists(target); i++) {
      target = dir.resolve(name + "." + i);
    }
    return Files.move(file, target, StandardCopyOption.ATOMIC_MOVE);
  }
}
