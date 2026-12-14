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
 * Puts one cap on the memory used by the aggregator's state stores (on-disk RocksDB databases).
 *
 * Normally every piece of storage gets its own memory cache. With several counters, each split into
 * up to 12 partitions plus standby replicas (spare copies), that adds up to dozens of caches,
 * enough to push the container over its memory limit and get it killed. Here they all share one
 * cache of a fixed size.
 */
public final class BoundedRocksDb implements RocksDBConfigSetter {
  static {
    // Load RocksDB's native library now: this class is set up before Kafka Streams would load it.
    RocksDB.loadLibrary();
  }

  /** The total memory, in bytes, that all state stores in this aggregator may use for caching. */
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
    // nothing to free: the shared cache lives as long as the program
  }
}
