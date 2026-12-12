package io.avian.view;

import io.avian.common.KafkaSettings;
import io.avian.common.Topics;
import io.avian.common.model.CellCount;
import io.avian.common.model.EffortCount;
import io.avian.common.model.HistoryEvent;
import io.avian.common.serde.JsonSerde;
import io.dropwizard.lifecycle.Managed;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import org.duckdb.DuckDBAppender;
import org.duckdb.DuckDBConnection;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 24 hours of map history, by arrival time, in an embedded DuckDB database.
 *
 * <p>The aggregator writes 10-second bucket <em>deltas</em> to {@code avian.history} inside its
 * exactly-once transactions. This store reads them with {@code read_committed} and sums them per
 * (generation, bucket, cell, species). The map at time T is then one query: everything in the
 * generation that was current at T (the last Clear before T), up to T.
 *
 * <p>Each view replica rebuilds its own copy from the topic at startup (the topic keeps 25 hours),
 * like the live map. Clears are kept as markers, so scrubbing back past a Clear shows the old,
 * archived map. A Clear that retains species writes CARRY records: the retained totals the new
 * generation starts from, so the map at any time in it is "carried + buckets so far".
 */
public final class HistoryStore implements Managed {
  private static final Logger LOG = LoggerFactory.getLogger(HistoryStore.class);
  static final long BUCKET_MS = 10_000;

  private final ViewConfiguration cfg;
  private final Deserializer<HistoryEvent> deser = JsonSerde.of(HistoryEvent.class).deserializer();
  private final Object db = new Object(); // serializes access to the single connection
  private Connection conn;
  private KafkaConsumer<String, byte[]> consumer;
  private Thread thread;
  private volatile boolean running;
  private volatile boolean caughtUp;
  private volatile long lastPruneMs;

  public HistoryStore(ViewConfiguration cfg) {
    this.cfg = cfg;
  }

  long retentionMs() {
    return Duration.ofHours(cfg.getHistoryRetentionHours()).toMillis();
  }

  // ------------------------------------------------------------------ lifecycle

  @Override
  public void start() throws Exception {
    Path file = Path.of(cfg.getHistoryDir(), "avian-history-" + cfg.getInstanceId() + ".duckdb");
    Files.createDirectories(file.getParent());
    Files.deleteIfExists(file); // rebuilt from the topic: the topic is the source of truth
    Files.deleteIfExists(Path.of(file + ".wal"));
    Class.forName("org.duckdb.DuckDBDriver");
    conn = DriverManager.getConnection("jdbc:duckdb:" + file);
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

    KafkaSettings kafka = cfg.getKafka();
    Properties p = kafka.baseProperties();
    p.put(ConsumerConfig.CLIENT_ID_CONFIG, "avian-history-" + cfg.getInstanceId());
    p.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
    p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
    p.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "20000");
    p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
    consumer = new KafkaConsumer<>(kafka.withOverrides(p));
    running = true;
    thread = new Thread(this::run, "history-store");
    thread.setDaemon(true);
    thread.start();
  }

  @Override
  public void stop() throws SQLException {
    running = false;
    if (consumer != null) {
      consumer.wakeup();
    }
    if (thread != null) {
      try {
        thread.join(5000);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
    synchronized (db) {
      if (conn != null) {
        conn.close();
      }
    }
  }

  public boolean caughtUp() {
    return caughtUp;
  }

  public boolean isHealthy() {
    return running;
  }

  private void run() {
    try {
      List<TopicPartition> parts = consumer.partitionsFor(Topics.HISTORY).stream()
          .map(pi -> new TopicPartition(pi.topic(), pi.partition())).toList();
      consumer.assign(parts);
      consumer.seekToBeginning(parts);
      Map<TopicPartition, Long> end = consumer.endOffsets(parts);
      while (running) {
        ConsumerRecords<String, byte[]> batch = consumer.poll(Duration.ofMillis(250));
        if (!batch.isEmpty()) {
          ingest(batch);
        }
        if (!caughtUp && parts.stream().allMatch(tp -> consumer.position(tp) >= end.get(tp))) {
          caughtUp = true;
          LOG.info("History caught up");
        }
        if (System.currentTimeMillis() - lastPruneMs > Duration.ofMinutes(5).toMillis()) {
          prune();
        }
      }
    } catch (WakeupException e) {
      // shutting down
    } catch (Exception e) {
      LOG.error("History consumer died", e);
      running = false;
    } finally {
      consumer.close();
    }
  }

  /** Sums the batch's deltas in memory first, then one batched upsert per table. */
  private void ingest(ConsumerRecords<String, byte[]> batch) throws SQLException {
    Map<String, long[]> sight = new HashMap<>();
    Map<String, String[]> sightIds = new HashMap<>();
    Map<String, long[]> eff = new HashMap<>();
    Map<String, String[]> effIds = new HashMap<>();
    Map<Long, Long> resets = new HashMap<>();
    Map<String, HistoryEvent> carry = new HashMap<>(); // absolute: the last one per key wins
    long cutoff = System.currentTimeMillis() - retentionMs();
    for (ConsumerRecord<String, byte[]> r : batch) {
      HistoryEvent e = deser.deserialize(r.topic(), r.value());
      if (e == null || e.type() == null) {
        continue;
      }
      switch (e.type()) {
        case RESET -> resets.merge(e.gen(), e.atMs(), Math::min);
        case CARRY -> carry.put(e.key(), e);
        case SIGHTINGS -> {
          if (e.bucketMs() < cutoff) {
            continue;
          }
          String k = e.key();
          long[] v = sight.computeIfAbsent(k, x -> new long[2]);
          v[0] += e.sightings();
          v[1] += e.birds();
          sightIds.putIfAbsent(k, new String[] {String.valueOf(e.gen()),
              String.valueOf(e.bucketMs()), e.cell(), e.species()});
        }
        case EFFORT -> {
          if (e.bucketMs() < cutoff) {
            continue;
          }
          String k = e.key();
          long[] v = eff.computeIfAbsent(k, x -> new long[2]);
          v[0] += e.checklists();
          v[1] += e.minutes();
          effIds.putIfAbsent(k, new String[] {String.valueOf(e.gen()),
              String.valueOf(e.bucketMs()), e.cell()});
        }
        default -> { }
      }
    }
    synchronized (db) {
      conn.setAutoCommit(false);
      try (Statement st = conn.createStatement()) {
        DuckDBConnection duck = conn.unwrap(DuckDBConnection.class);
        if (!sight.isEmpty()) {
          try (DuckDBAppender ap = duck.createAppender("main", "staging_sightings")) {
            for (Map.Entry<String, long[]> en : sight.entrySet()) {
              String[] id = sightIds.get(en.getKey());
              ap.beginRow().append(Long.parseLong(id[0])).append(Long.parseLong(id[1]))
                  .append(id[2]).append(id[3]).append(en.getValue()[0]).append(en.getValue()[1])
                  .endRow();
            }
          }
          st.execute("INSERT INTO sightings SELECT * FROM staging_sightings ON CONFLICT DO UPDATE"
              + " SET sightings = sightings + EXCLUDED.sightings, birds = birds + EXCLUDED.birds");
          st.execute("DELETE FROM staging_sightings");
        }
        if (!eff.isEmpty()) {
          try (DuckDBAppender ap = duck.createAppender("main", "staging_effort")) {
            for (Map.Entry<String, long[]> en : eff.entrySet()) {
              String[] id = effIds.get(en.getKey());
              ap.beginRow().append(Long.parseLong(id[0])).append(Long.parseLong(id[1]))
                  .append(id[2]).append(en.getValue()[0]).append(en.getValue()[1]).endRow();
            }
          }
          st.execute("INSERT INTO effort SELECT * FROM staging_effort ON CONFLICT DO UPDATE SET"
              + " checklists = checklists + EXCLUDED.checklists,"
              + " minutes = minutes + EXCLUDED.minutes");
          st.execute("DELETE FROM staging_effort");
        }
        if (!carry.isEmpty()) {
          try (PreparedStatement ps = conn.prepareStatement("INSERT INTO carried VALUES"
              + " (?, ?, ?, ?, ?) ON CONFLICT DO UPDATE SET sightings = EXCLUDED.sightings,"
              + " birds = EXCLUDED.birds")) {
            for (HistoryEvent e : carry.values()) {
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
        if (!resets.isEmpty()) {
          try (PreparedStatement ps = conn.prepareStatement("INSERT INTO resets VALUES (?, ?)"
              + " ON CONFLICT DO UPDATE SET at_ms = LEAST(at_ms, EXCLUDED.at_ms)")) {
            for (Map.Entry<Long, Long> en : resets.entrySet()) {
              ps.setLong(1, en.getKey());
              ps.setLong(2, en.getValue());
              ps.executeUpdate();
            }
          }
        }
        conn.commit();
      } catch (SQLException e) {
        conn.rollback();
        throw e;
      } finally {
        conn.setAutoCommit(true);
      }
    }
  }

  /** Drops buckets older than the retention; keeps the latest older Clear so lookups still work. */
  private void prune() throws SQLException {
    lastPruneMs = System.currentTimeMillis();
    long cutoff = lastPruneMs - retentionMs();
    synchronized (db) {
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

  // ------------------------------------------------------------------ queries

  /** The Clear in effect at time T: [generation, startedAt], or [0, null] before any Clear. */
  private long[] generationAt(long atMs) throws SQLException {
    try (PreparedStatement ps = conn.prepareStatement(
        "SELECT gen, at_ms FROM resets WHERE at_ms <= ? ORDER BY at_ms DESC LIMIT 1")) {
      ps.setLong(1, atMs);
      try (ResultSet rs = ps.executeQuery()) {
        return rs.next() ? new long[] {rs.getLong(1), rs.getLong(2)} : new long[] {0, -1};
      }
    }
  }

  public Payloads.HistoricalMap mapAt(long atMs, long currentGeneration) throws SQLException {
    synchronized (db) {
      long[] g = generationAt(atMs);
      List<CellCount> cells = new ArrayList<>();
      // Carried-in totals (species a Clear retained) plus this generation's buckets up to T.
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
      return new Payloads.HistoricalMap(atMs, g[0], currentGeneration, g[0] != currentGeneration,
          g[1] < 0 ? null : g[1], Payloads.Totals.of(cells, effort), cells, effort);
    }
  }

  /** Activity per step (all generations) plus Clear markers, for the scrubber. */
  /** Earliest activity or Clear in [from, to], minus a little padding; never earlier than from. */
  long fittedFrom(long from, long to) throws SQLException {
    Long first = null;
    synchronized (db) {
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
    long pad = Math.max(BUCKET_MS, (to - first) / 20); // 5% breathing room before the first bar
    long fitted = Math.min(first - pad, to - MIN_FIT_SPAN_MS);
    return Math.max(from, fitted);
  }

  /** Shortest span a fitted timeline shows: 30 bars of 10 s, enough to read a trend. */
  static final long MIN_FIT_SPAN_MS = 5 * 60_000L;

  public Payloads.Timeline timeline(long fromMs, long toMs, int points) throws SQLException {
    return timeline(fromMs, toMs, points, false);
  }

  /**
   * @param fit start the axis just before the first activity or Clear in range, so a few minutes of
   *     data fills the width instead of sitting in the last sliver of a mostly empty hour.
   */
  public Payloads.Timeline timeline(long fromMs, long toMs, int points, boolean fit)
      throws SQLException {
    long requestedFrom = fromMs;
    if (fit) {
      fromMs = fittedFrom(fromMs, toMs);
    }
    long span = Math.max(BUCKET_MS, toMs - fromMs);
    long step = Math.max(BUCKET_MS,
        (long) Math.ceil(span / (double) Math.max(1, points) / BUCKET_MS) * BUCKET_MS);
    synchronized (db) {
      List<Payloads.TimelinePoint> pts = new ArrayList<>();
      try (PreparedStatement ps = conn.prepareStatement(
          "SELECT (bucket - ?) // ? AS i, SUM(sightings), SUM(birds) FROM sightings"
              + " WHERE bucket >= ? AND bucket <= ? GROUP BY i ORDER BY i")) {
        ps.setLong(1, fromMs);
        ps.setLong(2, step);
        ps.setLong(3, fromMs);
        ps.setLong(4, toMs);
        try (ResultSet rs = ps.executeQuery()) {
          while (rs.next()) {
            pts.add(new Payloads.TimelinePoint(fromMs + rs.getLong(1) * step, rs.getLong(2),
                rs.getLong(3)));
          }
        }
      }
      List<Payloads.ResetMark> resets = new ArrayList<>();
      try (PreparedStatement ps = conn.prepareStatement(
          "SELECT gen, at_ms FROM resets WHERE at_ms >= ? AND at_ms <= ? ORDER BY at_ms")) {
        ps.setLong(1, fromMs);
        ps.setLong(2, toMs);
        try (ResultSet rs = ps.executeQuery()) {
          while (rs.next()) {
            resets.add(new Payloads.ResetMark(rs.getLong(1), rs.getLong(2)));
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
      return new Payloads.Timeline(fromMs, toMs, step, earliest, pts, resets, caughtUp,
          requestedFrom);
    }
  }
}
