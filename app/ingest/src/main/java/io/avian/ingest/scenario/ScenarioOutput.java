package io.avian.ingest.scenario;

import java.io.IOException;

/**
 * Where a batch goes. KAFKA mode: all of it into Kafka in one transaction. FILES mode: sightings,
 * checklists and fixes as inbox files (through the normal file path), and the routes and zones,
 * which the player publishes itself, straight to Kafka.
 */
final class ScenarioOutput {
  private final ScenarioKafkaSender kafka;
  private final ScenarioFileWriter files;

  ScenarioOutput(ScenarioKafkaSender kafka, ScenarioFileWriter files) {
    this.kafka = kafka;
    this.files = files;
  }

  /** The Kafka side, for the auto-reset's transaction across the Clear. */
  ScenarioKafkaSender kafka() {
    return kafka;
  }

  /** Sends the batch stamped with {@code gen}; returns the number of inbox files written. */
  int send(ScenarioMode mode, String runId, ScenarioBatch b, long gen) throws IOException {
    if (mode == ScenarioMode.KAFKA) {
      kafka.send(b, gen);
      return 0;
    }
    if (b.hasRoutesOrZones()) {
      kafka.sendRoutesAndZones(b, gen); // before the files: a route precedes its leg's fixes
    }
    return b.hasFileData() ? files.write(runId, b) : 0;
  }
}
