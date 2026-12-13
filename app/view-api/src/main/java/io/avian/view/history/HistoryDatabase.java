package io.avian.view.history;

import io.avian.view.ViewConfiguration;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;

/**
 * The embedded DuckDB database behind the history: one connection, used under one lock. It is
 * recreated empty at every start; the {@code avian.history} topic is the source of truth.
 */
final class HistoryDatabase {
  private final Object lock = new Object();
  private final Connection conn;

  private HistoryDatabase(Connection conn) {
    this.conn = conn;
  }

  static HistoryDatabase create(ViewConfiguration cfg)
      throws IOException, SQLException, ClassNotFoundException {
    Path file = Path.of(cfg.getHistoryDir(), "avian-history-" + cfg.getInstanceId() + ".duckdb");
    Files.createDirectories(file.getParent());
    Files.deleteIfExists(file); // rebuilt from the topic: the topic is the source of truth
    Files.deleteIfExists(Path.of(file + ".wal"));
    Class.forName("org.duckdb.DuckDBDriver");
    Connection conn = DriverManager.getConnection("jdbc:duckdb:" + file);
    try (Statement st = conn.createStatement()) {
      st.execute("SET memory_limit='" + cfg.getHistoryMemoryLimit() + "'");
      st.execute("SET threads=2");
      st.execute("CREATE TABLE sightings (gen BIGINT, bucket BIGINT, cell VARCHAR, species VARCHAR,"
          + " sightings BIGINT, birds BIGINT, PRIMARY KEY (gen, bucket, cell, species))");
      st.execute("CREATE TABLE effort (gen BIGINT, bucket BIGINT, cell VARCHAR,"
          + " checklists BIGINT, minutes BIGINT, PRIMARY KEY (gen, bucket, cell))");
      st.execute("CREATE TABLE resets (gen BIGINT PRIMARY KEY, at_ms BIGINT)");
      st.execute("CREATE TABLE carried (gen BIGINT, cell VARCHAR, species VARCHAR,"
          + " sightings BIGINT, birds BIGINT, PRIMARY KEY (gen, cell, species))");
      // Staging tables: a batch is bulk-loaded with the Appender, then merged in one statement.
      st.execute("CREATE TABLE staging_sightings (gen BIGINT, bucket BIGINT, cell VARCHAR,"
          + " species VARCHAR, sightings BIGINT, birds BIGINT)");
      st.execute("CREATE TABLE staging_effort (gen BIGINT, bucket BIGINT, cell VARCHAR,"
          + " checklists BIGINT, minutes BIGINT)");
    }
    return new HistoryDatabase(conn);
  }

  /** Hold this while using {@link #connection()}: the connection is not thread-safe. */
  Object lock() {
    return lock;
  }

  Connection connection() {
    return conn;
  }

  void close() throws SQLException {
    synchronized (lock) {
      conn.close();
    }
  }
}
