package io.avian.ingest.scenario;

/**
 * How the scenario player sends: KAFKA straight into Kafka, or FILES through the inbox folder like
 * real files.
 */
public enum ScenarioMode { KAFKA, FILES }
