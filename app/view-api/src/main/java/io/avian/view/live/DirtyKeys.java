package io.avian.view.live;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The keys that changed since the last update was sent. One thread can add while another takes
 * them.
 */
final class DirtyKeys {
  private final Set<String> keys = ConcurrentHashMap.newKeySet();

  void add(String key) {
    keys.add(key);
  }

  /** Removes and returns the keys marked since the last call. */
  List<String> drain() {
    List<String> out = new ArrayList<>();
    for (String k : keys) {
      if (keys.remove(k)) {
        out.add(k);
      }
    }
    return out;
  }
}
