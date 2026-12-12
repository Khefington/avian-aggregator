package io.avian.aggregator;

import java.util.Map;
import org.apache.kafka.streams.state.RocksDBConfigSetter;
import org.rocksdb.BlockBasedTableConfig;
import org.rocksdb.Cache;
import org.rocksdb.LRUCache;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;
import org.rocksdb.WriteBufferManager;

/**
 * Caps RocksDB's native (off-heap) memory for the whole process.
 *
 * <p>By default every store instance gets its own block cache and write buffers. With 2 counters x
 * 3 stores x up to 12 partitions, plus standbys, that's dozens of instances, enough native memory
 * to get the container OOM-killed under its limit. Here all instances share one LRU cache, and the
 * memtables are charged against that same cache, as the Kafka Streams memory-management guide
 * recommends.
 */
public final class BoundedRocksDb implements RocksDBConfigSetter {
  static {
    // Kafka Streams loads the native library when it opens the first store; this class is
    // initialised earlier (when the config is parsed), so load it here first.
    RocksDB.loadLibrary();
  }

  /** Total native memory for block cache + memtables, all stores in this JVM. */
  static final long TOTAL_BYTES =
      Long.getLong("avian.rocksdb.total.mb", Long.parseLong(
          System.getenv().getOrDefault("ROCKSDB_TOTAL_MB", "96"))) * 1024 * 1024;
  private static final double MEMTABLE_SHARE = 0.5;

  private static final Cache CACHE = new LRUCache(TOTAL_BYTES, -1, false, 0.1);
  private static final WriteBufferManager WRITE_BUFFERS =
      new WriteBufferManager((long) (TOTAL_BYTES * MEMTABLE_SHARE), CACHE);

  @Override
  public void setConfig(String storeName, Options options, Map<String, Object> configs) {
    BlockBasedTableConfig table = (BlockBasedTableConfig) options.tableFormatConfig();
    table.setBlockCache(CACHE);
    table.setCacheIndexAndFilterBlocks(true);
    table.setPinTopLevelIndexAndFilter(true);
    options.setTableFormatConfig(table);
    options.setWriteBufferManager(WRITE_BUFFERS);
    options.setWriteBufferSize(4L * 1024 * 1024);
    options.setMaxWriteBufferNumber(2);
  }

  @Override
  public void close(String storeName, Options options) {
    // The cache and write-buffer manager are shared by every store: never close them here.
  }
}
