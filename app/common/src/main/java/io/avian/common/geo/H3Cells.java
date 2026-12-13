package io.avian.common.geo;

import com.uber.h3core.H3Core;
import java.io.IOException;
import java.io.UncheckedIOException;

/**
 * Snaps a latitude/longitude to an H3 hexagon. Aggregating raw coordinates would give one bucket per
 * sighting; hexagons give a stable grid where counts add up into a heat map.
 *
 * <p>Resolution 4 cells average about 1,770 km^2 (edge about 22 km), roughly 4,500 cells across the
 * continental US: detailed enough to show regional patterns, coarse enough to stay readable.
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
