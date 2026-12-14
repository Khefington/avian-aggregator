import { cellToLatLng } from "h3-js";

/** A hexagon's name from its center, for example "38.90°N 77.04°W". */
export function hexName(cell: string): string {
  const [lat, lon] = cellToLatLng(cell);
  return `${Math.abs(lat).toFixed(2)}°${lat >= 0 ? "N" : "S"} ${Math.abs(lon).toFixed(2)}°${lon < 0 ? "W" : "E"}`;
}
