package io.avian.common.sim;

/** Points along a flyway's center line, optionally shifted sideways. Coordinates are {lat, lon}. */
final class RouteGeometry {

  private RouteGeometry() {}

  /**
   * Point at fraction f (0 = north end, 1 = south end) of the polyline, shifted offsetKm sideways
   * (positive = east of a southbound line). The sideways direction comes from a short window
   * around the point, not the current segment, so the offset turns smoothly through corners.
   */
  static double[] along(double[][] pts, double f, double offsetKm) {
    double[] c = center(pts, f);
    double[] ahead = center(pts, Math.min(1, f + 0.03));
    double[] behind = center(pts, Math.max(0, f - 0.03));
    double dLat = ahead[0] - behind[0];
    double dLon = (ahead[1] - behind[1]) * Math.cos(Math.toRadians(c[0]));
    double len = Math.hypot(dLat, dLon);
    double lat = c[0];
    double lon = c[1];
    if (len > 0) {
      double deg = offsetKm / 111.0;
      lat += -dLon / len * deg;
      lon += dLat / len * deg / Math.cos(Math.toRadians(lat));
    }
    return new double[] {lat, lon};
  }

  /** Point at fraction f of the polyline's length (in degrees), on the center line. */
  static double[] center(double[][] pts, double f) {
    double[] seg = new double[pts.length - 1];
    double total = 0;
    for (int i = 0; i < seg.length; i++) {
      seg[i] = Math.hypot(pts[i + 1][0] - pts[i][0], pts[i + 1][1] - pts[i][1]);
      total += seg[i];
    }
    double target = Math.max(0, Math.min(1, f)) * total;
    int i = 0;
    while (i < seg.length - 1 && target > seg[i]) {
      target -= seg[i];
      i++;
    }
    double u = seg[i] == 0 ? 0 : target / seg[i];
    return new double[] {pts[i][0] + (pts[i + 1][0] - pts[i][0]) * u,
        pts[i][1] + (pts[i + 1][1] - pts[i][1]) * u};
  }
}
