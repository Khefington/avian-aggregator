package io.avian.common.sim;

import java.util.List;

/** Where the simulated birders live. */
public final class BirderCities {

  /**
   * Cities with a weight that roughly follows their population, so bigger cities send out more
   * checklists.
   */
  public static final List<BirderCity> CITIES = List.of(
      new BirderCity(40.71, -74.00, 10), new BirderCity(34.05, -118.24, 9), new BirderCity(41.88, -87.63, 7),
      new BirderCity(29.76, -95.37, 6), new BirderCity(33.45, -112.07, 5), new BirderCity(39.95, -75.17, 5),
      new BirderCity(29.42, -98.49, 3), new BirderCity(32.72, -117.16, 4), new BirderCity(32.78, -96.80, 5),
      new BirderCity(30.27, -97.74, 4), new BirderCity(30.33, -81.66, 2), new BirderCity(37.77, -122.42, 6),
      new BirderCity(39.96, -83.00, 2), new BirderCity(47.61, -122.33, 5), new BirderCity(39.74, -104.99, 4),
      new BirderCity(38.90, -77.04, 5), new BirderCity(42.36, -71.06, 5), new BirderCity(36.16, -86.78, 2),
      new BirderCity(45.52, -122.68, 4), new BirderCity(36.17, -115.14, 2), new BirderCity(42.33, -83.05, 3),
      new BirderCity(44.98, -93.27, 3), new BirderCity(33.75, -84.39, 5), new BirderCity(25.76, -80.19, 4),
      new BirderCity(27.95, -82.46, 3), new BirderCity(40.76, -111.89, 2), new BirderCity(39.10, -94.58, 2),
      new BirderCity(38.63, -90.20, 2), new BirderCity(29.95, -90.07, 2), new BirderCity(35.08, -106.65, 1),
      new BirderCity(32.22, -110.97, 2), new BirderCity(35.78, -78.64, 2), new BirderCity(35.23, -80.84, 2),
      new BirderCity(40.44, -79.99, 2), new BirderCity(41.50, -81.69, 2), new BirderCity(38.58, -121.49, 2),
      new BirderCity(41.26, -95.93, 1), new BirderCity(43.62, -116.20, 1), new BirderCity(45.78, -108.50, 0.5),
      new BirderCity(46.80, -100.78, 0.5));

  private BirderCities() {}
}
