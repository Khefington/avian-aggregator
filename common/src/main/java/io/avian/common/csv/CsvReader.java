package io.avian.common.csv;

import java.io.BufferedReader;
import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NoSuchElementException;

/**
 * Minimal RFC 4180 reader: header row, comma separator, double-quote quoting with {@code ""}
 * escapes. Quoted fields may not span lines (sighting rows never need that). Blank lines are
 * skipped but still counted, so line numbers in reject reports match what an editor shows.
 */
public final class CsvReader implements Closeable {

  /** A data row with its 1-based data-row index (header excluded) and physical file line. */
  public record Row(long dataIndex, long fileLine, Map<String, String> values) {}

  private final BufferedReader reader;
  private final List<String> header;
  private long fileLine = 1; // header was line 1
  private long dataIndex = 0;
  private Row next;

  public CsvReader(BufferedReader reader) throws IOException {
    this.reader = reader;
    String headerLine = reader.readLine();
    if (headerLine == null) {
      throw new IOException("File is empty: expected a header row");
    }
    if (headerLine.startsWith("﻿")) {
      headerLine = headerLine.substring(1); // strip UTF-8 BOM written by spreadsheet exports
    }
    List<String> names = new ArrayList<>();
    for (String h : split(headerLine)) {
      names.add(h.trim().toLowerCase(Locale.ROOT));
    }
    this.header = List.copyOf(names);
  }

  public List<String> header() {
    return header;
  }

  public boolean hasNext() {
    if (next == null) {
      next = readRow();
    }
    return next != null;
  }

  public Row next() {
    if (!hasNext()) {
      throw new NoSuchElementException();
    }
    Row r = next;
    next = null;
    return r;
  }

  /** Skips {@code n} data rows; used to resume a partially committed file. */
  public void skip(long n) {
    for (long i = 0; i < n && hasNext(); i++) {
      next();
    }
  }

  private Row readRow() {
    try {
      String line;
      while ((line = reader.readLine()) != null) {
        fileLine++;
        if (line.isBlank()) {
          continue;
        }
        List<String> fields = split(line);
        Map<String, String> values = new LinkedHashMap<>();
        for (int i = 0; i < header.size(); i++) {
          values.put(header.get(i), i < fields.size() ? fields.get(i).trim() : "");
        }
        if (fields.size() != header.size()) {
          values.put("__field_count_mismatch__", fields.size() + " fields, expected " + header.size());
        }
        dataIndex++;
        return new Row(dataIndex, fileLine, values);
      }
      return null;
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  static List<String> split(String line) {
    List<String> out = new ArrayList<>();
    StringBuilder cur = new StringBuilder();
    boolean quoted = false;
    for (int i = 0; i < line.length(); i++) {
      char c = line.charAt(i);
      if (quoted) {
        if (c == '"') {
          if (i + 1 < line.length() && line.charAt(i + 1) == '"') {
            cur.append('"');
            i++;
          } else {
            quoted = false;
          }
        } else {
          cur.append(c);
        }
      } else if (c == '"') {
        quoted = true;
      } else if (c == ',') {
        out.add(cur.toString());
        cur.setLength(0);
      } else {
        cur.append(c);
      }
    }
    out.add(cur.toString());
    return out;
  }

  @Override
  public void close() throws IOException {
    reader.close();
  }
}
