package io.avian.ingest.scenario;

import java.io.IOException;

/**
 * Decides where a batch goes. KAFKA mode: all of it into Kafka in one transaction. FILES mode:
 * sightings, checklists and fixes as inbox files (the normal file route), and the routes and zones,
 * which the player publishes itself, straight to Kafka.
 */
final class ScenarioOutput {
  private final ScenarioKafkaSender kafka;
  private final ScenarioFileWriter files;

  ScenarioOutput(ScenarioKafkaSender kafka, ScenarioFileWriter files) {
    this.kafka = kafka;
    this.files = files;
  }

  /** The Kafka side, used by the automatic Clear for its transaction across the Clear. */
  ScenarioKafkaSender kafka() {
    return kafka;
  }

  /**
   * Sends the batch stamped with the generation gen, and returns how many inbox files were written.
   */
  int send(ScenarioMode mode, String runId, ScenarioBatch b, long gen) throws IOException {
    if (mode == ScenarioMode.KAFKA) {
      kafka.send(b, gen);
      return 0;
    }
    if (b.hasRoutesOrZones()) {
      // before the files: a route must arrive before its leg's fixes
      kafka.sendRoutesAndZones(b, gen);
    }
    return b.hasFileData() ? files.write(runId, b) : 0;
  }
}
