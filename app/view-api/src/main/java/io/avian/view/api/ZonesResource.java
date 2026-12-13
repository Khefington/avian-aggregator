package io.avian.view.api;

import io.avian.common.model.Zone;
import io.avian.view.live.AggregateView;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * {@code GET /api/zones}: the zones on the map right now (published by the scenario player and
 * removed by a Clear), as a GeoJSON FeatureCollection. Polygons carry their ring; control zones are
 * a Point with a {@code radiusKm} property. The live stream carries the same zones.
 */
@Path("/zones")
@Produces("application/geo+json")
public class ZonesResource {
  private final AggregateView view;

  public ZonesResource(AggregateView view) {
    this.view = view;
  }

  @GET
  public Map<String, Object> zones() {
    List<Map<String, Object>> features = new ArrayList<>();
    view.layers().zones().stream().sorted(Comparator.comparing(Zone::zoneId))
        .forEach(z -> features.add(feature(z)));
    Map<String, Object> out = new LinkedHashMap<>();
    out.put("type", "FeatureCollection");
    out.put("features", features);
    return out;
  }

  private static Map<String, Object> feature(Zone z) {
    Map<String, Object> props = new LinkedHashMap<>();
    props.put("id", z.zoneId());
    props.put("kind", z.kind());
    props.put("name", z.name());
    Map<String, Object> geometry = new LinkedHashMap<>();
    if (z.ring() != null) {
      geometry.put("type", "Polygon");
      geometry.put("coordinates", List.of(z.ring()));
    } else {
      geometry.put("type", "Point");
      geometry.put("coordinates", new double[] {z.lon(), z.lat()});
      props.put("radiusKm", z.radiusKm());
    }
    Map<String, Object> f = new LinkedHashMap<>();
    f.put("type", "Feature");
    f.put("properties", props);
    f.put("geometry", geometry);
    return f;
  }
}
