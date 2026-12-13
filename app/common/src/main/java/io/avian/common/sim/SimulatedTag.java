package io.avian.common.sim;

import io.avian.common.model.RoutePlan;

/** One tagged bird's fixed identity and its current leg. */
final class SimulatedTag {
  String id;
  String species;
  FlywayRoute flyway;
  boolean northbound; // direction of the current (or first) leg
  RoutePlan plan;     // null until the first leg starts
}
