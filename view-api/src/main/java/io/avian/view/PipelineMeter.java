package io.avian.view;

import io.avian.common.Topics;
import io.avian.common.metrics.RateWindow;
import io.avian.common.model.CellCount;
import io.dropwizard.lifecycle.Managed;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Two numbers for "are we keeping up?", computed on the server on a fixed cadence:
 *
 * <ul>
 *   <li><b>processed per second</b>: growth of the counted sightings on this replica, sampled every
 *       second and averaged over 5 s. Kafka hands committed data to read_committed consumers in
 *       bursts (one per aggregator commit), so a browser-side rate between arbitrary messages swung
 *       from 0 to 3× the truth; this one is steady when the input is.
 *   <li><b>backlog</b>: sighting records in Kafka that the aggregator has not processed yet, i.e. its
 *       consumer-group lag on {@code avian.sightings.raw} (last stable offset minus committed
 *       offset, summed over partitions). It is the same figure {@code kafka-consumer-groups.sh
 *       --describe} reports. While transactions are in flight it also includes their commit
 *       markers (at most one per partition per transaction), so it reads 0 exactly when idle.
 * </ul>
 */
public final class PipelineMeter implements Managed {
  private static final Logger LOG = LoggerFactory.getLogger(PipelineMeter.class);

  /** What the browser shows. {@code backlog} is null while Kafka can't be asked. */
  public record Pipeline(long processedPerSecond, Long backlog, long sampledAtMs) {}

  private final ViewConfiguration cfg;
  private final AggregateView view;
  private final Consumer<Pipeline> sink;
  private final RateWindow processed = new RateWindow(5_000);
  private ScheduledExecutorService exec;
  private Admin admin;
  private long lastTotal = -1;
  private volatile Long backlog;
  private volatile Pipeline latest = new Pipeline(0, null, System.currentTimeMillis());

  public PipelineMeter(ViewConfiguration cfg, AggregateView view, Consumer<Pipeline> sink) {
    this.cfg = cfg;
    this.view = view;
    this.sink = sink;
  }

  public Pipeline latest() {
    return latest;
  }

  @Override
  public void start() {
    Properties p = cfg.getKafka().withOverrides(cfg.getKafka().baseProperties());
    p.put(AdminClientConfig.CLIENT_ID_CONFIG, "avian-view-meter-" + cfg.getInstanceId());
    p.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "5000");
    p.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "8000");
    admin = Admin.create(p);
    // Two threads: a slow Kafka lag query must never delay the 1 s rate sample, or deltas bunch
    // up and the rate swings (measured: ±86% before, with the query on the same thread).
    exec = Executors.newScheduledThreadPool(2, r -> new Thread(r, "pipeline-meter"));
    exec.scheduleAtFixedRate(this::sampleSafely, 1, 1, TimeUnit.SECONDS);
    exec.scheduleWithFixedDelay(() -> backlog = lag(), 0, 2, TimeUnit.SECONDS);
  }

  @Override
  public void stop() throws InterruptedException {
    if (exec != null) {
      exec.shutdownNow();
      exec.awaitTermination(5, TimeUnit.SECONDS);
    }
    if (admin != null) {
      admin.close();
    }
  }

  private void sampleSafely() {
    try {
      sampleRate();
      latest = new Pipeline(Math.round(processed.perSecond()), backlog,
          System.currentTimeMillis());
      sink.accept(latest);
    } catch (RuntimeException e) {
      LOG.warn("Pipeline sample failed", e);
    }
  }

  private void sampleRate() {
    long total = 0;
    for (CellCount c : view.cells()) {
      total += c.sightings();
    }
    if (lastTotal >= 0 && total < lastTotal) {
      processed.reset(); // a Clear: start the average afresh rather than report a negative rate
    } else if (lastTotal >= 0) {
      processed.add(total - lastTotal);
    }
    lastTotal = total;
  }

  private Long lag() {
    try {
      Map<TopicPartition, OffsetAndMetadata> committed = admin
          .listConsumerGroupOffsets(cfg.getAggregatorGroupId())
          .partitionsToOffsetAndMetadata().get(8, TimeUnit.SECONDS);
      Map<TopicPartition, OffsetSpec> latestSpec = new HashMap<>();
      Map<TopicPartition, OffsetSpec> earliestSpec = new HashMap<>();
      for (int i = 0; i < cfg.getKafka().getPartitions(); i++) {
        TopicPartition tp = new TopicPartition(Topics.RAW, i);
        latestSpec.put(tp, OffsetSpec.latest());
        earliestSpec.put(tp, OffsetSpec.earliest());
      }
      var ends = admin.listOffsets(latestSpec,
          new ListOffsetsOptions(IsolationLevel.READ_COMMITTED)).all().get(8, TimeUnit.SECONDS);
      var starts = admin.listOffsets(earliestSpec).all().get(8, TimeUnit.SECONDS);
      long total = 0;
      for (var e : ends.entrySet()) {
        OffsetAndMetadata c = committed.get(e.getKey());
        long from = c != null ? c.offset() : starts.get(e.getKey()).offset();
        total += Math.max(0, e.getValue().offset() - from);
      }
      return total;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return null;
    } catch (Exception e) {
      LOG.debug("Lag query failed: {}", e.toString());
      return null;
    }
  }
}
