/** Mirrors io.avian.common.model.CellCount */
export interface CellCount {
  cell: string;
  species: string;
  sightings: number;
  birds: number;
  lastObservedAtMs: number;
  /** Set only for species a Clear retained: counted since that Clear (effort restarts at a Clear). */
  sightingsSinceClear?: number;
  birdsSinceClear?: number;
}

/** Birds to divide by observer hours: only those counted since the last Clear. */
export const birdsForEffort = (c: CellCount) => c.birdsSinceClear ?? c.birds;

/** Mirrors io.avian.common.model.EffortCount: observer effort per H3 cell. */
export interface EffortCount {
  cell: string;
  checklists: number;
  minutes: number;
}

export interface Totals {
  sightings: number;
  birds: number;
  keys: number;
  checklists: number;
  minutes: number;
}

export interface ResetStatus {
  resetId: number;
  partitionsReset: number;
  partitionCount: number;
  complete: boolean;
  /** Species the current Clear kept; empty when it cleared everything. */
  retainSpecies?: string[];
}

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

/** Mirrors io.avian.common.model.RoutePlan: where a tagged bird is expected to fly on one leg. */
export interface RoutePlan {
  tagId: string;
  species: string;
  startMs: number;
  endMs: number;
  /** [lon, lat] at evenly spaced moments from start to end. */
  path: [number, number][];
}

/** Mirrors io.avian.common.model.Track: one tagged bird's path on its current leg. */
export interface Track {
  tagId: string;
  species: string;
  /** Every fix counted for this tag (exactly once). */
  fixes: number;
  /** [lon, lat, fixedAtMs], oldest first, at most 120 (older ones thinned out). */
  points: [number, number, number][];
  /** The current leg's predicted route, if the bird has one. */
  plan?: RoutePlan;
}

/** Mirrors io.avian.common.model.Zone: a polygon (ring) or a circle (lon, lat, radiusKm). */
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

export interface Timeline {
  fromMs: number;
  toMs: number;
  stepMs: number;
  earliestMs: number | null;
  points: { t: number; sightings: number; birds: number }[];
  resets: { resetId: number; atMs: number }[];
  caughtUp: boolean;
  /** The start that was asked for; fromMs is later when the axis was fitted to the activity. */
  requestedFromMs: number;
}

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
  /** Sightings sent per second, averaged over 5 s (same window as Pipeline.processedPerSecond). */
  sentPerSecond: number;
  filesWritten: number;
  /** Sighting files still waiting in the inbox: FILES mode's part of the backlog. */
  inboxWaitingFiles?: number;
  lastError?: string;
  stoppedReason?: string;
  error?: string;
  autoReset?: {
    atSeconds: number;
    retainSpecies: string[];
    /** Set once the scenario has Cleared the map. */
    resetId?: number;
    stragglersSent: number;
    filesBeforeReset: number;
    oracleValid: boolean;
    note?: string;
  };
}

/** Server-side "are we keeping up?" numbers, pushed once a second on the live stream. */
export interface Pipeline {
  /** Sightings counted per second on this replica, averaged over 5 s. */
  processedPerSecond: number;
  /** Sighting records in Kafka the aggregator hasn't processed yet (its consumer lag); null if unknown. */
  backlog: number | null;
  sampledAtMs: number;
}

export type Metric = "sightings" | "birds" | "perHour";

export const keyOf = (c: Pick<CellCount, "cell" | "species">) => `${c.cell}|${c.species}`;

/** Below this much observer time in a hexagon, "birds per hour" is too noisy to show. */
export const MIN_EFFORT_MINUTES = 30;
