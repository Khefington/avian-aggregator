package io.avian.view.history;

import io.avian.common.model.CellCount;
import io.avian.common.model.EffortCount;
import io.avian.view.payload.HistoricalMap;
import io.avian.view.payload.ResetMark;
import io.avian.view.payload.Timeline;
import io.avian.view.payload.TimelinePoint;
import io.avian.view.payload.Totals;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

/**
 * Reads the history: the map at a moment (everything in the generation current at that time, up to
 * that time, plus what a Clear carried into it), and the timeline the slider draws.
 */
final class HistoryQueries {
  static final long BUCKET_MS = 10_000;
  /** The shortest span a fitted timeline shows: 30 bars of 10 seconds, enough to see a trend. */
  static final long MIN_FIT_SPAN_MS = 5 * 60_000L;

  private final HistoryDatabase db;

  HistoryQueries(HistoryDatabase db) {
    this.db = db;
  }

  /** The Clear in effect at time T, as [generation, start time], or [0, null] before any Clear. */
  private long[] generationAt(Connection conn, long atMs) throws SQLException {
    try (PreparedStatement ps = conn.prepareStatement(
        "SELECT gen, at_ms FROM resets WHERE at_ms <= ? ORDER BY at_ms DESC LIMIT 1")) {
      ps.setLong(1, atMs);
      try (ResultSet rs = ps.executeQuery()) {
        return rs.next() ? new long[] {rs.getLong(1), rs.getLong(2)} : new long[] {0, -1};
      }
    }
  }

  HistoricalMap mapAt(long atMs, long currentGeneration) throws SQLException {
    synchronized (db.lock()) {
      Connection conn = db.connection();
      long[] g = generationAt(conn, atMs);
      List<CellCount> cells = new ArrayList<>();
      // Totals carried in by a Clear (retained species) plus this generation's buckets up to T.
      try (PreparedStatement ps = conn.prepareStatement(
          "SELECT cell, species, SUM(s), SUM(b), SUM(since_s), SUM(since_b), MAX(carried) FROM ("
              + " SELECT cell, species, sightings s, birds b, 0 since_s, 0 since_b, 1 carried"
              + "   FROM carried WHERE gen = ?"
              + " UNION ALL"
              + " SELECT cell, species, sightings, birds, sightings, birds, 0"
              + "   FROM sightings WHERE gen = ? AND bucket <= ?"
              + ") GROUP BY cell, species")) {
        ps.setLong(1, g[0]);
        ps.setLong(2, g[0]);
        ps.setLong(3, atMs);
        try (ResultSet rs = ps.executeQuery()) {
          while (rs.next()) {
            boolean carried = rs.getInt(7) == 1;
            cells.add(new CellCount(rs.getString(1), rs.getString(2), rs.getLong(3), rs.getLong(4),
                0, carried ? rs.getLong(5) : null, carried ? rs.getLong(6) : null));
          }
        }
      }
      List<EffortCount> effort = new ArrayList<>();
      try (PreparedStatement ps = conn.prepareStatement(
          "SELECT cell, SUM(checklists), SUM(minutes) FROM effort"
              + " WHERE gen = ? AND bucket <= ? GROUP BY cell")) {
        ps.setLong(1, g[0]);
        ps.setLong(2, atMs);
        try (ResultSet rs = ps.executeQuery()) {
          while (rs.next()) {
            effort.add(new EffortCount(rs.getString(1), rs.getLong(2), rs.getLong(3)));
          }
        }
      }
      return new HistoricalMap(atMs, g[0], currentGeneration, g[0] != currentGeneration,
          g[1] < 0 ? null : g[1], Totals.of(cells, effort), cells, effort);
    }
  }

  /**
   * The earliest activity or Clear between from and to, minus a little margin; never earlier than
   * from.
   */
  long fittedFrom(long from, long to) throws SQLException {
    Long first = null;
    synchronized (db.lock()) {
      Connection conn = db.connection();
      try (PreparedStatement ps = conn.prepareStatement(
          "SELECT LEAST((SELECT MIN(bucket) FROM sightings WHERE bucket >= ? AND bucket <= ?),"
              + " (SELECT MIN(at_ms) FROM resets WHERE at_ms >= ? AND at_ms <= ?))")) {
        ps.setLong(1, from);
        ps.setLong(2, to);
        ps.setLong(3, from);
        ps.setLong(4, to);
        try (ResultSet rs = ps.executeQuery()) {
          if (rs.next()) {
            long v = rs.getLong(1);
            first = rs.wasNull() ? null : v;
          }
        }
      }
    }
    if (first == null) {
      return from; // nothing in range: show the range as asked
    }
    long pad = Math.max(BUCKET_MS, (to - first) / 20); // a 5% margin before the first bar
    long fitted = Math.min(first - pad, to - MIN_FIT_SPAN_MS);
    return Math.max(from, fitted);
  }

  /**
   * Activity per step (all generations) plus Clear markers, for the slider.
   *
   * @param fit start the timeline just before the first activity or Clear, so a few minutes of data
   *   fill the width instead of a thin sliver at the end of a mostly empty hour
   */
  Timeline timeline(long fromMs, long toMs, int points, boolean fit, boolean caughtUp)
      throws SQLException {
    long requestedFrom = fromMs;
    if (fit) {
      fromMs = fittedFrom(fromMs, toMs);
    }
    long span = Math.max(BUCKET_MS, toMs - fromMs);
    long step = Math.max(BUCKET_MS,
        (long) Math.ceil(span / (double) Math.max(1, points) / BUCKET_MS) * BUCKET_MS);
    synchronized (db.lock()) {
      Connection conn = db.connection();
      List<TimelinePoint> pts = new ArrayList<>();
      try (PreparedStatement ps = conn.prepareStatement(
          "SELECT (bucket - ?) // ? AS i, SUM(sightings), SUM(birds) FROM sightings"
              + " WHERE bucket >= ? AND bucket <= ? GROUP BY i ORDER BY i")) {
        ps.setLong(1, fromMs);
        ps.setLong(2, step);
        ps.setLong(3, fromMs);
        ps.setLong(4, toMs);
        try (ResultSet rs = ps.executeQuery()) {
          while (rs.next()) {
            pts.add(new TimelinePoint(fromMs + rs.getLong(1) * step, rs.getLong(2),
                rs.getLong(3)));
          }
        }
      }
      List<ResetMark> resets = new ArrayList<>();
      try (PreparedStatement ps = conn.prepareStatement(
          "SELECT gen, at_ms FROM resets WHERE at_ms >= ? AND at_ms <= ? ORDER BY at_ms")) {
        ps.setLong(1, fromMs);
        ps.setLong(2, toMs);
        try (ResultSet rs = ps.executeQuery()) {
          while (rs.next()) {
            resets.add(new ResetMark(rs.getLong(1), rs.getLong(2)));
          }
        }
      }
      Long earliest = null;
      try (Statement st = conn.createStatement();
           ResultSet rs = st.executeQuery("SELECT MIN(bucket) FROM sightings")) {
        if (rs.next()) {
          long v = rs.getLong(1);
          earliest = rs.wasNull() ? null : v;
        }
      }
      return new Timeline(fromMs, toMs, step, earliest, pts, resets, caughtUp,
          requestedFrom);
    }
  }
}
