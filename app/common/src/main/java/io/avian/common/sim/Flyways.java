package io.avian.common.sim;

import java.util.List;

/**
 * The center lines of North America's four flyways (Atlantic, Mississippi, Central, Pacific), north
 * to south. Simplified for the demo.
 */
public final class Flyways {
  public static final List<FlywayRoute> ALL = List.of(
      new FlywayRoute("Pacific", new double[][] {
          {60.5, -149.5}, {55.0, -131.0}, {49.0, -123.0}, {45.5, -122.6}, {40.5, -122.2},
          {37.5, -121.0}, {34.5, -118.5}, {32.6, -115.5}, {27.5, -111.0}}),
      new FlywayRoute("Central", new double[][] {
          {56.0, -111.0}, {52.0, -106.0}, {49.0, -103.5}, {45.5, -100.5}, {41.0, -99.0},
          {37.5, -98.5}, {34.0, -100.5}, {30.5, -98.0}, {27.0, -97.6}}),
      new FlywayRoute("Mississippi", new double[][] {
          {55.0, -97.0}, {50.5, -95.5}, {47.0, -93.5}, {43.5, -91.2}, {40.0, -90.5},
          {36.5, -89.8}, {33.0, -90.8}, {30.0, -91.0}, {29.2, -90.2}}),
      new FlywayRoute("Atlantic", new double[][] {
          {52.0, -66.0}, {47.0, -68.5}, {44.0, -69.5}, {41.8, -71.0}, {39.4, -75.0},
          {36.8, -76.2}, {33.5, -79.0}, {30.5, -81.4}, {26.5, -80.6}}));

  private Flyways() {}
}
