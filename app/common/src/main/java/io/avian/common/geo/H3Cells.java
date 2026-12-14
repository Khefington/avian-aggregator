package io.avian.common.geo;

import com.uber.h3core.H3Core;
import java.io.IOException;
import java.io.UncheckedIOException;

/**
 * Finds the map hexagon (H3 cell) a latitude and longitude falls in. Counting by exact coordinates
 * would give every sighting its own spot; a fixed grid of hexagons lets sightings add up into a
 * heat map. At the size used here, a hexagon covers about 1,770 square km (about 22 km per side),
 * roughly 4,500 hexagons across the lower 48 states.
 */
public final class H3Cells {
  private static final H3Core H3 = load();

  private final int resolution;

  public H3Cells(int resolution) {
    if (resolution < 0 || resolution > 15) {
      throw new IllegalArgumentException("H3 resolution must be 0..15, was " + resolution);
    }
    this.resolution = resolution;
  }

  public int resolution() {
    return resolution;
  }

  public String cellOf(double latitude, double longitude) {
    return H3.latLngToCellAddress(latitude, longitude, resolution);
  }

  private static H3Core load() {
    try {
      return H3Core.newInstance();
    } catch (IOException e) {
      throw new UncheckedIOException("Cannot load the H3 native library", e);
    }
  }
}
