package io.avian.common.model;

import com.fasterxml.jackson.annotation.JsonInclude;

/**
 * Envelope for the raw input topics: a sighting, a checklist, a GPS fix, or a reset marker.
 *
 * @param resetGen for SIGHTING / CHECKLIST: the reset id the producer knew about when the data was
 *     accepted (0 = no reset yet). For RESET: the id of this reset. The aggregator counts data only
 *     if its {@code resetGen} equals the last reset that partition processed, so anything accepted
 *     before a reset can never be counted after it, even if it arrives late.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record RawEvent(Type type, long resetGen, Sighting sighting, Checklist checklist,
    ResetMarker reset, Fix fix) {

  public enum Type {
    SIGHTING,
    CHECKLIST,
    RESET,
    FIX
  }

  public static RawEvent of(Sighting sighting, long resetGen) {
    return new RawEvent(Type.SIGHTING, resetGen, sighting, null, null, null);
  }

  public static RawEvent of(Checklist checklist, long resetGen) {
    return new RawEvent(Type.CHECKLIST, resetGen, null, checklist, null, null);
  }

  public static RawEvent of(Fix fix, long resetGen) {
    return new RawEvent(Type.FIX, resetGen, null, null, null, fix);
  }

  public static RawEvent of(ResetMarker reset) {
    return new RawEvent(Type.RESET, reset.resetId(), null, null, reset, null);
  }
}
