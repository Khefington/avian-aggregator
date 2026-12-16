package io.avian.ingest.scenario;

/**
 * The counters as they stood when a run started; RunMeter measures the run as the difference.
 *
 * @param startedAtMs when the run started
 * @param sent SentMessages.total() at the start
 * @param inFiles SentMessages.inFiles() at the start
 * @param linesHandled inbox file lines the ingest service had handled (sent on, rejected, or dropped
 *   by a Clear) at the start
 * @param backlog the aggregators' backlog in Kafka at the start (consumer lag), 0 if unknown
 */
record RunBaseline(long startedAtMs, long sent, long inFiles, long linesHandled, long backlog) {}
