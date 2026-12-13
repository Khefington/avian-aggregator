package io.avian.view.live;

import io.avian.common.Topics;
import io.avian.common.model.AggEvent;
import io.avian.common.model.AggEventType;
import io.avian.common.model.Track;
import io.avian.common.model.Zone;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The globe's live layers: tagged birds' tracks (with their predicted routes) and the zones the
 * scenario player published. Filled from {@code avian.tracks.agg} and {@code avian.zones.agg}; a
 * Clear's tombstones remove entries like any other key.
 */
public final class LiveLayers {
  private final Map<String, Track> tracks = new ConcurrentHashMap<>();
  private final Map<String, Zone> zones = new ConcurrentHashMap<>();
  private final DirtyKeys dirtyTracks = new DirtyKeys();
  private final DirtyKeys dirtyZones = new DirtyKeys();

  /** True if the topic is one of these layers' (and the record was applied). */
  boolean apply(String topic, String key, AggEvent event) {
    if (Topics.TRACKS_AGG.equals(topic)) {
      if (event == null) {
        tracks.remove(key);
      } else if (event.type() == AggEventType.TRACK) {
        tracks.put(key, event.track());
      }
      dirtyTracks.add(key);
      return true;
    }
    if (Topics.ZONES_AGG.equals(topic)) {
      if (event == null) {
        zones.remove(key);
      } else if (event.type() == AggEventType.ZONE) {
        zones.put(key, event.zone());
      }
      dirtyZones.add(key);
      return true;
    }
    return false;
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
    return dirtyTracks.drain();
  }

  /** Removes and returns the zone ids that changed since the last call. */
  List<String> drainDirtyZones() {
    return dirtyZones.drain();
  }
}
