package io.avian.ingest.scenario;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/** Tests the arithmetic behind a run's sent and processed averages. */
class RunMeterTest {
  private static final long T0 = 1_000_000;

  private final SentMessages sent = new SentMessages();
  private final AtomicLong linesHandled = new AtomicLong();
  private final AtomicReference<Long> backlog = new AtomicReference<>(0L);
  private final RunMeter meter = new RunMeter(sent, linesHandled::get, backlog::get, () -> { });

  @Test
  void nothingBeforeTheFirstRun() {
    assertThat(meter.current(0)).isNull();
  }

  @Test
  void whileSendingProcessedIsSentMinusTheBacklog() {
    meter.begin(T0);
    sent.toKafka(10_000);
    meter.observe(T0 + 1_000, 4_000L, true);
    RunThroughput r = meter.current(1_000);
    assertThat(r.sent()).isEqualTo(10_000);
    assertThat(r.sentPerSecond()).isEqualTo(10_000);
    assertThat(r.processed()).isEqualTo(6_000);
    assertThat(r.processedPerSecond()).isEqualTo(6_000);
    assertThat(r.caughtUp()).isFalse();
  }

  @Test
  void finishedAfterTwoQuietReadingsTimedFromTheFirstAndExact() {
    meter.begin(T0);
    sent.toKafka(10_000);
    meter.observe(T0 + 1_000, 4_000L, true);
    meter.observe(T0 + 2_000, 0L, false);
    assertThat(meter.current(1_000).caughtUp()).isFalse();
    meter.observe(T0 + 2_250, 0L, false);
    RunThroughput r = meter.current(1_000);
    assertThat(r.caughtUp()).isTrue();
    assertThat(r.processed()).isEqualTo(10_000);
    assertThat(r.processingMs()).isEqualTo(2_000);
    assertThat(r.processedPerSecond()).isEqualTo(5_000);

    meter.observe(T0 + 9_000, 0L, false); // final: later readings change nothing
    assertThat(meter.current(1_000)).isEqualTo(r);
  }

  @Test
  void aBatchStillOnItsWayAfterStoppingDelaysTheEnd() {
    meter.begin(T0);
    sent.toKafka(10_000);
    meter.observe(T0 + 2_000, 0L, false);
    sent.toKafka(500); // a step that was sending when the run stopped commits now
    meter.observe(T0 + 2_250, 0L, false);
    assertThat(meter.current(1_000).caughtUp()).isFalse();
    meter.observe(T0 + 2_500, 0L, false);
    RunThroughput r = meter.current(1_000);
    assertThat(r.caughtUp()).isTrue();
    assertThat(r.processed()).isEqualTo(10_500);
    assertThat(r.processingMs()).isEqualTo(2_250);
  }

  @Test
  void aBacklogLeftFromBeforeTheRunIsProcessedDuringItAndCounts() {
    backlog.set(3_000L);
    meter.begin(T0);
    sent.toKafka(7_000);
    meter.observe(T0 + 1_000, 0L, false);
    meter.observe(T0 + 1_250, 0L, false);
    RunThroughput r = meter.current(500);
    assertThat(r.backlogAtStart()).isEqualTo(3_000);
    assertThat(r.processed()).isEqualTo(10_000);
    assertThat(r.sent()).isEqualTo(7_000);
  }

  @Test
  void inboxLinesNotYetHandledAreNotProcessed() {
    meter.begin(T0);
    sent.toFiles(1_000);
    sent.toKafka(10); // routes and zones go straight to Kafka
    linesHandled.set(400);
    meter.observe(T0 + 1_000, 0L, false);
    meter.observe(T0 + 1_250, 0L, false);
    RunThroughput r = meter.current(1_000);
    assertThat(r.caughtUp()).isFalse();
    assertThat(r.processed()).isEqualTo(410);

    linesHandled.set(1_000);
    meter.observe(T0 + 1_500, 0L, false);
    meter.observe(T0 + 1_750, 0L, false);
    assertThat(meter.current(1_000).processed()).isEqualTo(1_010);
    assertThat(meter.current(1_000).caughtUp()).isTrue();
  }

  @Test
  void processedNeverGoesBackAndAMissingReadingIsSkipped() {
    meter.begin(T0);
    sent.toKafka(1_000);
    meter.observe(T0 + 1_000, 200L, true);
    meter.observe(T0 + 1_250, 260L, true); // transaction markers can make the backlog jump
    meter.observe(T0 + 1_500, null, true);
    assertThat(meter.current(1_000).processed()).isEqualTo(800);
  }

  @Test
  void aNewRunStartsFromZero() {
    meter.begin(T0);
    sent.toKafka(1_000);
    meter.observe(T0 + 500, 0L, false);
    meter.observe(T0 + 750, 0L, false);
    meter.begin(T0 + 10_000);
    RunThroughput r = meter.current(0);
    assertThat(r.sent()).isZero();
    assertThat(r.processed()).isZero();
    assertThat(r.caughtUp()).isFalse();
  }
}
