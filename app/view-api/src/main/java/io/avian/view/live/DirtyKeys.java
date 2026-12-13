package io.avian.view.live;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/** Keys changed since the last broadcast. Safe to add from one thread while another drains. */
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
