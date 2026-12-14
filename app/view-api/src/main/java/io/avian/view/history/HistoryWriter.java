package io.avian.view.history;

import io.avian.common.model.HistoryEvent;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Map;
import org.duckdb.DuckDBAppender;
import org.duckdb.DuckDBConnection;

/**
 * Saves added-up batches into the history database (one transaction each) and deletes old history.
 */
final class HistoryWriter {
  private final HistoryDatabase db;

  HistoryWriter(HistoryDatabase db) {
    this.db = db;
  }

  /**
   * Buckets are added to what is stored; carried totals replace it; for a Clear the earliest time
   * is kept.
   */
  void write(HistoryBatch b) throws SQLException {
    synchronized (db.lock()) {
      Connection conn = db.connection();
      conn.setAutoCommit(false);
      try (Statement st = conn.createStatement()) {
        DuckDBConnection duck = conn.unwrap(DuckDBConnection.class);
        if (!b.sightings.isEmpty()) {
          try (DuckDBAppender ap = duck.createAppender("main", "staging_sightings")) {
            for (Map.Entry<String, long[]> en : b.sightings.entrySet()) {
              String[] id = b.sightingIds.get(en.getKey());
              ap.beginRow().append(Long.parseLong(id[0])).append(Long.parseLong(id[1]))
                  .append(id[2]).append(id[3]).append(en.getValue()[0]).append(en.getValue()[1])
                  .endRow();
            }
          }
          st.execute("INSERT INTO sightings SELECT * FROM staging_sightings ON CONFLICT DO UPDATE"
              + " SET sightings = sightings + EXCLUDED.sightings, birds = birds + EXCLUDED.birds");
          st.execute("DELETE FROM staging_sightings");
        }
        if (!b.effort.isEmpty()) {
          try (DuckDBAppender ap = duck.createAppender("main", "staging_effort")) {
            for (Map.Entry<String, long[]> en : b.effort.entrySet()) {
              String[] id = b.effortIds.get(en.getKey());
              ap.beginRow().append(Long.parseLong(id[0])).append(Long.parseLong(id[1]))
                  .append(id[2]).append(en.getValue()[0]).append(en.getValue()[1]).endRow();
            }
          }
          st.execute("INSERT INTO effort SELECT * FROM staging_effort ON CONFLICT DO UPDATE SET"
              + " checklists = checklists + EXCLUDED.checklists,"
              + " minutes = minutes + EXCLUDED.minutes");
          st.execute("DELETE FROM staging_effort");
        }
        writeCarries(conn, b);
        writeResets(conn, b);
        conn.commit();
      } catch (SQLException e) {
        conn.rollback();
        throw e;
      } finally {
        conn.setAutoCommit(true);
      }
    }
  }

  private static void writeCarries(Connection conn, HistoryBatch b) throws SQLException {
    if (b.carry.isEmpty()) {
      return;
    }
    try (PreparedStatement ps = conn.prepareStatement("INSERT INTO carried VALUES"
        + " (?, ?, ?, ?, ?) ON CONFLICT DO UPDATE SET sightings = EXCLUDED.sightings,"
        + " birds = EXCLUDED.birds")) {
      for (HistoryEvent e : b.carry.values()) {
        ps.setLong(1, e.gen());
        ps.setString(2, e.cell());
        ps.setString(3, e.species());
        ps.setLong(4, e.sightings());
        ps.setLong(5, e.birds());
        ps.addBatch();
      }
      ps.executeBatch();
    }
  }

  private static void writeResets(Connection conn, HistoryBatch b) throws SQLException {
    if (b.resets.isEmpty()) {
      return;
    }
    try (PreparedStatement ps = conn.prepareStatement("INSERT INTO resets VALUES (?, ?)"
        + " ON CONFLICT DO UPDATE SET at_ms = LEAST(at_ms, EXCLUDED.at_ms)")) {
      for (Map.Entry<Long, Long> en : b.resets.entrySet()) {
        ps.setLong(1, en.getKey());
        ps.setLong(2, en.getValue());
        ps.executeUpdate();
      }
    }
  }

  /**
   * Deletes buckets older than the cutoff, but keeps the latest Clear before it so older lookups
   * still work.
   */
  void prune(long cutoff) throws SQLException {
    synchronized (db.lock()) {
      Connection conn = db.connection();
      try (PreparedStatement a = conn.prepareStatement("DELETE FROM sightings WHERE bucket < ?");
           PreparedStatement b = conn.prepareStatement("DELETE FROM effort WHERE bucket < ?");
           PreparedStatement c = conn.prepareStatement("DELETE FROM resets WHERE at_ms < ? AND gen <>"
               + " (SELECT gen FROM resets WHERE at_ms < ? ORDER BY at_ms DESC LIMIT 1)")) {
        a.setLong(1, cutoff);
        a.executeUpdate();
        b.setLong(1, cutoff);
        b.executeUpdate();
        c.setLong(1, cutoff);
        c.setLong(2, cutoff);
        c.executeUpdate();
      }
      try (Statement st = conn.createStatement()) {
        st.execute("DELETE FROM carried WHERE gen NOT IN (SELECT gen FROM resets)");
      }
    }
  }
}
