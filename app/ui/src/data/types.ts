/** The totals for one species in one hexagon (same as CellCount on the server). */
export interface CellCount {
  cell: string;
  species: string;
  sightings: number;
  birds: number;
  lastObservedAtMs: number;
  /**
   * Only set for a species a Clear retained: counted since that Clear (effort starts again at a
   * Clear).
   */
  sightingsSinceClear?: number;
  birdsSinceClear?: number;
}

/** The birds to divide by hours of looking: only those counted since the last Clear. */
export const birdsForEffort = (c: CellCount) => c.birdsSinceClear ?? c.birds;

/** Birding effort in one hexagon (same as EffortCount on the server). */
export interface EffortCount {
  cell: string;
  checklists: number;
  minutes: number;
}

/** Totals across the whole map. */
export interface Totals {
  sightings: number;
  birds: number;
  keys: number;
  checklists: number;
  minutes: number;
}

/** How far the latest Clear has got: how many partitions have applied it. */
export interface ResetStatus {
  resetId: number;
  partitionsReset: number;
  partitionCount: number;
  complete: boolean;
  /** The species the current Clear retained; empty when it cleared everything. */
  retainSpecies?: string[];
}

/** The whole live map, sent first on the stream and after a Clear. */
export interface Snapshot {
  type: "snapshot";
  seq: number;
  generatedAtMs: number;
  caughtUp: boolean;
  reset: ResetStatus;
  totals: Totals;
  cells: CellCount[];
  effort: EffortCount[];
  tracks?: Track[];
  zones?: ZoneRecord[];
}

/** A tagged bird's planned route for one leg (same as RoutePlan on the server). */
export interface RoutePlan {
  tagId: string;
  species: string;
  startMs: number;
  endMs: number;
  /** [longitude, latitude] at evenly spaced moments from start to end. */
  path: [number, number][];
}

/** One tagged bird's track on its current leg (same as Track on the server). */
export interface Track {
  tagId: string;
  species: string;
  /** Every fix counted for this bird (each exactly once). */
  fixes: number;
  /** [longitude, latitude, time], oldest first, at most 120 (older ones thinned out). */
  points: [number, number, number][];
  /** The current leg's planned route, if the bird has one. */
  plan?: RoutePlan;
}

/** A zone (same as Zone on the server): an outline (ring), or a circle (lon, lat, radiusKm). */
export interface ZoneRecord {
  zoneId: string;
  kind: "flyway" | "hpai" | "sanctuary";
  name: string;
  ring?: [number, number][];
  lon?: number;
  lat?: number;
  radiusKm?: number;
  createdAtMs: number;
}

/** What changed since the last update, as full values. */
export interface Diff {
  type: "diff";
  seq: number;
  generatedAtMs: number;
  reset: ResetStatus;
  totals: Totals;
  upserts: CellCount[];
  deletes: string[];
  effortUpserts: EffortCount[];
  effortDeletes: string[];
  trackUpserts?: Track[];
  trackDeletes?: string[];
  zoneUpserts?: ZoneRecord[];
  zoneDeletes?: string[];
}

/** The map at a moment in the past. */
export interface HistoricalMap {
  atMs: number;
  generation: number;
  currentGeneration: number;
  archived: boolean;
  generationStartedAtMs: number | null;
  totals: Totals;
  cells: CellCount[];
  effort: EffortCount[];
}

/** Activity over time, with Clear markers, for the history slider. */
export interface Timeline {
  fromMs: number;
  toMs: number;
  stepMs: number;
  earliestMs: number | null;
  points: { t: number; sightings: number; birds: number }[];
  resets: { resetId: number; atMs: number }[];
  caughtUp: boolean;
  /** The start that was asked for; fromMs is later when the timeline was fitted to the activity. */
  requestedFromMs: number;
}

/** The scenario player's state. */
export interface ScenarioStatus {
  running: boolean;
  runId?: string;
  mode?: "KAFKA" | "FILES";
  targetRate: number;
  durationSeconds?: number;
  startedAtMs?: number;
  elapsedMs: number;
  sentSightings: number;
  sentBirds: number;
  sentChecklists: number;
  sentMinutes: number;
  /** Every record the run sent: sightings, checklists, GPS fixes, routes and zones. */
  sentRecords: number;
  /** sentRecords per second over the whole run; kept after the run stops, until the next starts. */
  averagePerSecond: number;
  /** Sightings sent per second, averaged over 5 seconds (the same way as processedPerSecond). */
  sentPerSecond: number;
  filesWritten: number;
  /** Sighting files still waiting in the inbox: the FILES-mode part of the backlog. */
  inboxWaitingFiles?: number;
  lastError?: string;
  stoppedReason?: string;
  error?: string;
  autoReset?: {
    atSeconds: number;
    retainSpecies: string[];
    /** Set once the scenario has cleared the map. */
    resetId?: number;
    stragglersSent: number;
    filesBeforeReset: number;
    oracleValid: boolean;
    note?: string;
  };
}

/** The server's "are we keeping up?" numbers, sent once a second on the live stream. */
export interface Pipeline {
  /** Sightings counted per second by this view, averaged over 5 seconds. */
  processedPerSecond: number;
  /** Sightings in Kafka that the aggregator hasn't counted yet; null if unknown. */
  backlog: number | null;
  sampledAtMs: number;
}

/** What the map colors by: sightings, birds, or birds per hour of looking. */
export type Metric = "sightings" | "birds" | "perHour";

export const keyOf = (c: Pick<CellCount, "cell" | "species">) => `${c.cell}|${c.species}`;

/** With less looking than this in a hexagon, "birds per hour" is too unreliable to show. */
export const MIN_EFFORT_MINUTES = 30;
