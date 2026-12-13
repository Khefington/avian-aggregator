package io.avian.common.model;

import com.fasterxml.jackson.annotation.JsonInclude;

/**
 * Envelope for the raw input topics: a sighting, a checklist, a GPS fix, a tagged bird's predicted
 * route, a zone, or a reset marker.
 *
 * @param resetGen for data (everything but RESET): the reset id the producer knew about when the data was
 *     accepted (0 = no reset yet). For RESET: the id of this reset. The aggregator counts data only
 *     if its {@code resetGen} equals the last reset that partition processed, so anything accepted
 *     before a reset can never be counted after it, even if it arrives late.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record RawEvent(RawEventType type, long resetGen, Sighting sighting, Checklist checklist,
    ResetMarker reset, Fix fix, RoutePlan route, Zone zone) {

  public static RawEvent of(Sighting sighting, long resetGen) {
    return new RawEvent(RawEventType.SIGHTING, resetGen, sighting, null, null, null, null, null);
  }

  public static RawEvent of(Checklist checklist, long resetGen) {
    return new RawEvent(RawEventType.CHECKLIST, resetGen, null, checklist, null, null, null, null);
  }

  public static RawEvent of(Fix fix, long resetGen) {
    return new RawEvent(RawEventType.FIX, resetGen, null, null, null, fix, null, null);
  }

  public static RawEvent of(RoutePlan route, long resetGen) {
    return new RawEvent(RawEventType.ROUTE, resetGen, null, null, null, null, route, null);
  }

  public static RawEvent of(Zone zone, long resetGen) {
    return new RawEvent(RawEventType.ZONE, resetGen, null, null, null, null, null, zone);
  }

  public static RawEvent of(ResetMarker reset) {
    return new RawEvent(RawEventType.RESET, reset.resetId(), null, null, reset, null, null, null);
  }
}
