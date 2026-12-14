package io.avian.common.sim;

import io.avian.common.model.RoutePlan;

/** One simulated tagged bird: who it is (always the same) and the leg it is flying now. */
final class SimulatedTag {
  String id;
  String species;
  FlywayRoute flyway;
  boolean northbound; // the direction of the current (or first) leg
  RoutePlan plan;     // null until the first leg starts
}
