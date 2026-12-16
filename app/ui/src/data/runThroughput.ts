/**
 * A run's sent and processed averages, in messages of every kind (sightings, checklists, GPS fixes,
 * routes, zones). Kept after the run stops, until the next run starts.
 */
export interface RunThroughput {
  sent: number;
  /** Exact once caughtUp; before that, sent minus what is still waiting. */
  processed: number;
  /** Messages already waiting in Kafka when the run started; processed during it, so counted. */
  backlogAtStart: number;
  /** sent ÷ the time the run was sending. */
  sentPerSecond: number;
  /** processed ÷ processingMs. */
  processedPerSecond: number;
  /** From the start until the last message was processed (until now while catching up). */
  processingMs: number;
  /** Sending stopped and everything was processed: both averages are final. */
  caughtUp: boolean;
}
