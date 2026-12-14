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
 * The small database (DuckDB) that holds the history: one connection, used by one thread at a time.
 * It starts empty at every start and is refilled from avian.history, which is the real record.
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
    Files.deleteIfExists(file); // rebuilt from the topic, which is the real record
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
      // Holding tables: a batch is loaded here in bulk, then merged into the main tables in one
      // step.
      st.execute("CREATE TABLE staging_sightings (gen BIGINT, bucket BIGINT, cell VARCHAR,"
          + " species VARCHAR, sightings BIGINT, birds BIGINT)");
      st.execute("CREATE TABLE staging_effort (gen BIGINT, bucket BIGINT, cell VARCHAR,"
          + " checklists BIGINT, minutes BIGINT)");
    }
    return new HistoryDatabase(conn);
  }

  /** Hold this while using connection(): the connection can't be shared between threads. */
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
