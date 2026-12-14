package io.avian.ingest.inbox;

import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;

/** Small helpers for working with the inbox folders. */
final class InboxFiles {

  private InboxFiles() {}

  /** The files directly inside dir (not in subfolders). */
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
      return Long.MAX_VALUE; // gone or unreadable: skip it this time
    }
  }

  /** Moves a file into dir as name (or name.1, name.2 and so on if taken), in one step. */
  static Path moveUnique(Path file, Path dir, String name) throws IOException {
    // On Linux a rename silently replaces an existing file, so find a free name first.
    Path target = dir.resolve(name);
    for (int i = 1; Files.exists(target); i++) {
      target = dir.resolve(name + "." + i);
    }
    return Files.move(file, target, StandardCopyOption.ATOMIC_MOVE);
  }
}
