package io.avian.common.sim;

/** A rough outline of the lower 48 states, used to keep simulated birders on land. */
final class Lower48 {

  /** The outline as (longitude, latitude) points. A birder placed outside it is placed again. */
  private static final double[][] LOWER_48 = {
      {-124.7, 48.4}, {-123.0, 49.0}, {-95.2, 49.0}, {-89.6, 48.0}, {-84.8, 46.9}, {-82.4, 45.3},
      {-82.5, 42.0}, {-79.0, 42.8}, {-79.2, 43.5}, {-76.5, 44.2}, {-74.9, 45.0}, {-71.5, 45.0},
      {-69.2, 47.4}, {-67.8, 47.1}, {-67.0, 44.8}, {-70.0, 43.7}, {-70.6, 42.0}, {-73.8, 40.6},
      {-74.0, 39.5}, {-75.5, 38.4}, {-76.0, 36.9}, {-75.5, 35.2}, {-77.9, 33.9}, {-80.9, 32.0},
      {-81.4, 30.4}, {-80.0, 26.7}, {-80.4, 25.2}, {-81.2, 25.1}, {-82.7, 27.5}, {-82.8, 29.2},
      {-84.3, 30.0}, {-86.5, 30.4}, {-89.6, 30.2}, {-89.4, 29.0}, {-91.0, 29.2}, {-93.8, 29.7},
      {-94.8, 29.3}, {-97.2, 27.6}, {-97.4, 25.9}, {-99.1, 26.5}, {-100.3, 28.0}, {-101.4, 29.8},
      {-103.3, 29.0}, {-104.5, 29.6}, {-106.5, 31.8}, {-108.2, 31.3}, {-111.1, 31.3},
      {-114.8, 32.5}, {-117.1, 32.5}, {-118.4, 33.7}, {-120.6, 34.5}, {-121.9, 36.6},
      {-122.5, 37.8}, {-123.8, 39.8}, {-124.4, 42.0}, {-124.1, 46.2}};

  private Lower48() {}

  /** True if the point is inside the outline. */
  static boolean contains(double lat, double lon) {
    boolean inside = false;
    for (int i = 0, j = LOWER_48.length - 1; i < LOWER_48.length; j = i++) {
      double xi = LOWER_48[i][0];
      double yi = LOWER_48[i][1];
      double xj = LOWER_48[j][0];
      double yj = LOWER_48[j][1];
      if ((yi > lat) != (yj > lat) && lon < (xj - xi) * (lat - yi) / (yj - yi) + xi) {
        inside = !inside;
      }
    }
    return inside;
  }
}
