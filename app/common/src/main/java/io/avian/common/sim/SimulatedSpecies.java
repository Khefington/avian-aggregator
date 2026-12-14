package io.avian.common.sim;

import java.util.List;

/**
 * One simulated species: its name, how common it is overall, its largest flock, and where it is
 * common.
 */
public record SimulatedSpecies(String name, double weight, int maxFlock, List<Hotspot> hotspots) {}
