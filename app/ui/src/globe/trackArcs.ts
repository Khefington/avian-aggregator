import type { RoutePlan, Track } from "../data/types";
import { TRACK_BASE_HEIGHT } from "./globeStyle";

// Tracks are drawn as arcs high above the globe, deliberately exaggerated so a migration is obvious
// at a glance. A route's height follows the bird's progress along it, peaking mid-leg at about a
// quarter of the route's length (300 to 1,200 km).

const EARTH_KM = 6371;
const rad = (d: number) => (d * Math.PI) / 180;

/** The length of a [longitude, latitude] path over the Earth's surface, in km. */
export function pathLengthKm(path: [number, number][]): number {
  let km = 0;
  for (let i = 1; i < path.length; i++) {
    const [lo1, la1] = path[i - 1];
    const [lo2, la2] = path[i];
    const a = Math.sin(rad(la2 - la1) / 2) ** 2
      + Math.cos(rad(la1)) * Math.cos(rad(la2)) * Math.sin(rad(lo2 - lo1) / 2) ** 2;
    km += 2 * EARTH_KM * Math.asin(Math.min(1, Math.sqrt(a)));
  }
  return km;
}

/** The top of the arc, in meters. */
export function peakHeight(plan: RoutePlan): number {
  return Math.max(300, Math.min(1200, pathLengthKm(plan.path) * 0.25)) * 1000;
}

/** 0 at the leg's start, 1 at its end. */
export function progressAt(plan: RoutePlan, t: number): number {
  if (plan.endMs <= plan.startMs) return 1;
  return Math.max(0, Math.min(1, (t - plan.startMs) / (plan.endMs - plan.startMs)));
}

/** The height above the ground at a given progress along the route, in meters. */
export function arcHeight(plan: RoutePlan | undefined, progress: number): number {
  return plan ? TRACK_BASE_HEIGHT + peakHeight(plan) * Math.sin(Math.PI * progress) : TRACK_BASE_HEIGHT;
}

/** The planned route as [longitude, latitude, height] (its points are evenly spaced in time). */
export function routeArc(plan: RoutePlan): [number, number, number][] {
  const n = plan.path.length - 1;
  return plan.path.map(([lo, la], i) => [lo, la, arcHeight(plan, n === 0 ? 1 : i / n)]);
}

/**
 * The bird's real positions as [longitude, latitude, height], at most maxPoints, always keeping the
 * first and last.
 */
export function fixArc(t: Track, maxPoints: number): [number, number, number][] {
  const pts = t.points;
  const step = Math.max(1, Math.ceil(pts.length / maxPoints));
  const kept = pts.filter((_, i) => i % step === 0 || i === pts.length - 1);
  return kept.map(([lo, la, at]) => [lo, la, arcHeight(t.plan, t.plan ? progressAt(t.plan, at) : 0)]);
}
