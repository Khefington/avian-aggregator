package io.avian.view.live;

import io.avian.common.Topics;
import io.avian.common.model.AggEvent;
import io.avian.common.model.AggEventType;
import io.avian.common.model.Track;
import io.avian.common.model.Zone;
import java.util.Collection;
import java.util.List;

/**
 * The globe's live layers: tagged birds' tracks (with their planned routes) and the zones the
 * scenario player published. Filled from avian.tracks.agg and avian.zones.agg. A Clear hides them
 * the moment it is committed (see ClearFilter); its tombstones later remove them like any other key.
 */
public final class LiveLayers {
  private final StampedMap<Track> tracks = new StampedMap<>(Track::species);
  private final StampedMap<Zone> zones = new StampedMap<>(z -> null);

  /** True if the record belongs to one of these layers (and was applied). */
  boolean apply(String topic, String key, AggEvent event, ClearFilter filter) {
    if (Topics.TRACKS_AGG.equals(topic)) {
      if (event == null) {
        tracks.remove(key);
      } else if (event.type() == AggEventType.TRACK) {
        tracks.put(key, event.track(), event.generation(), filter);
      }
      return true;
    }
    if (Topics.ZONES_AGG.equals(topic)) {
      if (event == null) {
        zones.remove(key);
      } else if (event.type() == AggEventType.ZONE) {
        zones.put(key, event.zone(), event.generation(), filter);
      }
      return true;
    }
    return false;
  }

  /** Removes the tracks and zones a newly committed Clear hides; returns how many. */
  int purge(ClearFilter filter) {
    return tracks.purge(filter) + zones.purge(filter);
  }

  public Collection<Track> tracks() {
    return tracks.values();
  }

  public Track track(String tagId) {
    return tracks.get(tagId);
  }

  public Collection<Zone> zones() {
    return zones.values();
  }

  public Zone zone(String zoneId) {
    return zones.get(zoneId);
  }

  /** Removes and returns the tag ids whose tracks changed since the last call. */
  List<String> drainDirtyTracks() {
    return tracks.drainDirty();
  }

  /** Removes and returns the zone ids that changed since the last call. */
  List<String> drainDirtyZones() {
    return zones.drainDirty();
  }
}
