package io.avian.common.model;

/**
 * What a raw message holds: a sighting, a checklist, a Clear marker (RESET), a GPS fix, a planned
 * route, or a zone.
 */
public enum RawEventType {
  SIGHTING,
  CHECKLIST,
  RESET,
  FIX,
  ROUTE,
  ZONE
}
