package io.avian.common.sim;

final class SimulatedTag {
  String id;
  String species;
  FlywayRoute route;
  double offsetKm;   // fixed distance from the center line
  double phase;      // where in its loop the tag is at time 0
  double periodMs;   // one full loop: north end -> south end -> north end
}
