package io.avian.common.model;

import com.fasterxml.jackson.annotation.JsonInclude;
import java.util.List;

/**
 * A map zone published by the scenario player: a flyway, a nesting sanctuary or an avian-flu
 * control zone. Zones are data like sightings: stamped with a generation, counted exactly once,
 * and removed by every Clear. They have no species, so a Clear that keeps species still removes them.
 *
 * @param kind {@link #FLYWAY}, {@link #SANCTUARY} or {@link #HPAI}
 * @param ring a polygon's outline, {@code [lon, lat]} (flyways, sanctuaries); null for a circle
 * @param lon a circle's center longitude (control zones); null for a polygon
 * @param lat a circle's center latitude; null for a polygon
 * @param radiusKm a circle's radius; null for a polygon
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record Zone(String zoneId, String kind, String name, List<double[]> ring, Double lon,
    Double lat, Double radiusKm, long createdAtMs) {
  public static final String FLYWAY = "flyway";
  public static final String SANCTUARY = "sanctuary";
  public static final String HPAI = "hpai";

  public static Zone polygon(String zoneId, String kind, String name, List<double[]> ring,
      long createdAtMs) {
    return new Zone(zoneId, kind, name, ring, null, null, null, createdAtMs);
  }

  public static Zone circle(String zoneId, String kind, String name, double lon, double lat,
      double radiusKm, long createdAtMs) {
    return new Zone(zoneId, kind, name, null, lon, lat, radiusKm, createdAtMs);
  }
}
