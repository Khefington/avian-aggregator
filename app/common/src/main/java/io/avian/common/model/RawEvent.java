package io.avian.common.model;

import com.fasterxml.jackson.annotation.JsonInclude;

/**
 * One record on a raw topic: a sighting, a checklist, a GPS fix, a planned route, a zone, or a
 * Clear marker.
 *
 * @param resetGen for a record: the generation it was sent in (the latest Clear the sender knew
 *   about, 0 if none). For a Clear marker: this Clear's id. The aggregator only counts a record
 *   from the generation its partition is in, so a record sent before a Clear is never counted after
 *   it, even if it arrives late.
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
