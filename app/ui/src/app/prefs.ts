/**
 * Reads a choice this browser remembers. If the browser's storage is missing or full, nothing is
 * remembered.
 */
export function loadPref<T>(key: string, fallback: T): T {
  try {
    const v = localStorage.getItem(key);
    return v ? (JSON.parse(v) as T) : fallback;
  } catch {
    return fallback;
  }
}
/** Remembers a choice in this browser. */
export function savePref(key: string, v: unknown) {
  try {
    localStorage.setItem(key, JSON.stringify(v));
  } catch {
    // storage unavailable: the choice just isn't remembered
  }
}
