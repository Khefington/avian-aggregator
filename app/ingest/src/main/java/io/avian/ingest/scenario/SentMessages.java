package io.avian.ingest.scenario;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Every message the scenario player has sent since the service started, of every kind (sightings,
 * checklists, GPS fixes, routes, zones). A message counts once it is really out: its Kafka
 * transaction committed, or its line is in an inbox file. RunMeter takes the difference from a
 * run's start.
 */
final class SentMessages {
  private final AtomicLong total = new AtomicLong();
  private final AtomicLong inFiles = new AtomicLong();

  /** Messages committed to Kafka. */
  void toKafka(long n) {
    total.addAndGet(n);
  }

  /** Lines written into inbox files (FILES mode); the ingest service sends them on to Kafka. */
  void toFiles(long n) {
    total.addAndGet(n);
    inFiles.addAndGet(n);
  }

  long total() {
    return total.get();
  }

  long inFiles() {
    return inFiles.get();
  }
}
