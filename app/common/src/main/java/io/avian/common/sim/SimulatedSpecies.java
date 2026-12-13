package io.avian.common.sim;

import java.util.List;

public record SimulatedSpecies(String name, double weight, int maxFlock, List<Hotspot> hotspots) {}
