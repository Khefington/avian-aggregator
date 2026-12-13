package io.avian.common.sim;

import java.util.List;

/** The simulated species and where each is common (Gaussian hotspots). Real-ish, for the demo. */
public final class SpeciesCatalog {

  public static final List<SimulatedSpecies> SPECIES = List.of(
      new SimulatedSpecies("American Robin", 14, 3, List.of(new Hotspot(41, -88, 3), new Hotspot(40, -76, 3),
          new Hotspot(39, -105, 3), new Hotspot(45, -122, 2), new Hotspot(34, -84, 3))),
      new SimulatedSpecies("Northern Cardinal", 11, 2, List.of(new Hotspot(35, -85, 2.8),
          new Hotspot(40, -81, 2.5), new Hotspot(31, -96, 2.5))),
      new SimulatedSpecies("Blue Jay", 8, 3, List.of(new Hotspot(40, -78, 3), new Hotspot(43, -88, 2.5))),
      new SimulatedSpecies("Mallard", 9, 20, List.of(new Hotspot(44, -95, 3), new Hotspot(38, -90, 2.5),
          new Hotspot(39, -121, 2))),
      new SimulatedSpecies("Red-tailed Hawk", 7, 1, List.of(new Hotspot(38, -98, 4.5))),
      new SimulatedSpecies("Steller's Jay", 5, 3, List.of(new Hotspot(45, -122, 1.8),
          new Hotspot(39, -106, 2), new Hotspot(37.5, -120, 1.5))),
      new SimulatedSpecies("Greater Roadrunner", 3, 1, List.of(new Hotspot(32.5, -111, 2),
          new Hotspot(32.5, -105, 1.8), new Hotspot(31, -99, 1.8))),
      new SimulatedSpecies("Bald Eagle", 5, 2, List.of(new Hotspot(47.5, -122, 1.2),
          new Hotspot(45, -93, 1.8), new Hotspot(39, -76.5, 1.2), new Hotspot(29.5, -82, 1.5))),
      new SimulatedSpecies("Brown Pelican", 4, 15, List.of(new Hotspot(29.6, -90.5, 1.2),
          new Hotspot(27.3, -82.4, 0.8), new Hotspot(34, -118.8, 0.8))),
      new SimulatedSpecies("Sandhill Crane", 4, 200, List.of(new Hotspot(40.7, -99, 0.8),
          new Hotspot(33.8, -106.9, 0.7), new Hotspot(28, -81.6, 0.8))),
      new SimulatedSpecies("Painted Bunting", 2, 2, List.of(new Hotspot(30.5, -97.5, 1.8),
          new Hotspot(31.5, -81.5, 1))),
      new SimulatedSpecies("Black-capped Chickadee", 6, 6, List.of(new Hotspot(44.5, -90, 2),
          new Hotspot(46, -112, 2), new Hotspot(43, -73, 2))),
      new SimulatedSpecies("Anna's Hummingbird", 4, 1, List.of(new Hotspot(37.6, -122.1, 0.8),
          new Hotspot(34, -118.2, 1), new Hotspot(47.5, -122.3, 0.6))),
      new SimulatedSpecies("Cactus Wren", 2, 2, List.of(new Hotspot(33.4, -112, 1.2),
          new Hotspot(32.2, -106.5, 1.2))),
      new SimulatedSpecies("Snowy Egret", 3, 8, List.of(new Hotspot(29.3, -90.3, 1.2),
          new Hotspot(26.3, -80.8, 0.8), new Hotspot(37.6, -122, 0.7))),
      new SimulatedSpecies("Western Meadowlark", 4, 3, List.of(new Hotspot(42.5, -104, 2.5),
          new Hotspot(38, -100, 2.5))),
      new SimulatedSpecies("Florida Scrub-Jay", 1, 4, List.of(new Hotspot(28.4, -81.4, 0.5))),
      new SimulatedSpecies("Common Loon", 2, 2, List.of(new Hotspot(46.5, -93.5, 1.5),
          new Hotspot(44.5, -71.5, 1.2))));

  private SpeciesCatalog() {}
}
