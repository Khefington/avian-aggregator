package io.avian.ingest.scenario;

/**
 * A scenario run's two averages, in messages per second. Messages are every kind the player sends:
 * sightings, checklists, GPS fixes, routes and zones. Worked out by RunMeter.
 *
 * @param sent messages the run has sent
 * @param processed messages the aggregators have processed (committed) since the run started.
 *   Exact once caught up: exactly-once processing means every message is processed once. Before
 *   that it is the messages sent minus those still waiting, in Kafka or in inbox files
 * @param backlogAtStart messages already waiting in Kafka when the run started. They are processed
 *   during the run too, so they count in processed
 * @param sentPerSecond sent divided by the time the run was sending
 * @param processedPerSecond processed divided by processingMs
 * @param processingMs from the start until the last message was processed (until the latest
 *   reading while still catching up)
 * @param caughtUp true once sending has stopped and every message was processed; both averages are
 *   then final and stay until the next run starts
 */
public record RunThroughput(long sent, long processed, long backlogAtStart, long sentPerSecond,
    long processedPerSecond, long processingMs, boolean caughtUp) {

  static long perSecond(long count, long ms) {
    return ms <= 0 ? 0 : Math.round(count * 1000.0 / ms);
  }
}
