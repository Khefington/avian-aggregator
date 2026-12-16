# Architecture

Five diagrams, from the whole system down to individual methods. The Mermaid sources below render
on GitHub, GitLab and in VS Code; `docs/diagrams/` has the same diagrams as SVG files for offline
viewing, and `docs/check-diagrams.py` checks that every class and method named here exists in the
code. Terms are defined in [glossary.md](glossary.md).

1. [System overview](#1-system-overview): the pieces, front to back
2. [Backend data flow](#2-backend-data-flow): what happens to a record, in Kafka terms
3. [From file to browser, class by class](#3-from-file-to-browser-class-by-class): every call
4. [Backend classes](#4-backend-classes): the main classes and how they relate
5. [A clear, class by class](#5-a-clear-class-by-class): how the Clear button empties every view

## 1. System overview

Three services and a three-broker Kafka cluster run on Docker Swarm. Records only travel through
Kafka; the services never call each other, except the view passing scenario commands to ingest.
The scenario player either sends straight to Kafka (KAFKA mode) or writes CSV files into the inbox
(FILES mode), which then take the same path as any other file.

```mermaid
flowchart LR
  files["CSV files<br/>in the inbox folder"]
  subgraph ingest [ingest service]
    inbox["inbox reader"]
    player["scenario player<br/>simulated data"]
  end
  subgraph kafka [Kafka 4 cluster: 3 brokers, KRaft, 12 partitions per topic]
    raw[("raw topics<br/>sightings, effort,<br/>tracks, zones")]
    aggt[("aggregate topics<br/>+ history")]
  end
  agg["aggregator service<br/>Kafka Streams<br/>exactly_once_v2"]
  view["view service<br/>live map in memory<br/>history in DuckDB"]
  browser["Browser<br/>React: 2D map,<br/>3D globe, panels"]
  sr["Schema Registry"]
  kui["Kafbat UI"]

  files --> inbox
  inbox -- "records" --> raw
  player -- "records" --> raw
  raw --> agg
  agg -- "totals, history" --> aggt
  aggt --> view
  view -- "SSE: snapshot,<br/>then diffs" --> browser
  browser -. "Clear, history,<br/>scenario" .-> view
  view -. "clear markers" .-> raw
  view -. "scenario commands" .-> player
  sr -. "schemas" .- kafka
  kui -. "inspects" .- kafka
```

## 2. Backend data flow

What happens to one sighting, from file to screen. Each step names the Kafka mechanism first.

```mermaid
flowchart TB
  subgraph ingest [ingest service]
    A["Inbox: a writer renames NAME.csv.tmp to NAME.csv"]
    B["Claim: atomic rename into processing/<br/>only one ingest instance can win"]
    C["Parse and validate each row<br/>bad rows go to a rejects/ report"]
    D["Producer transaction: up to chunkSize records (5,000)<br/>plus one ledger entry, committed together"]
  end
  subgraph kafka1 [Kafka]
    E[("Raw topics: avian.sightings.raw, avian.effort.raw,<br/>avian.tracks.raw, avian.zones.raw<br/>the key picks the partition: hexagon, tag or zone")]
  end
  subgraph aggregator [aggregator service]
    F["Kafka Streams task, one per partition<br/>generation check: is this record from before a clear?"]
    G["State store update: the new total for the key"]
    H["One Streams transaction (exactly_once_v2):<br/>state store changelog + output records + input offsets"]
  end
  subgraph kafka2 [Kafka]
    I[("Aggregate topics, compacted: latest total per key<br/>avian.history: 10-second buckets")]
  end
  subgraph view [view service]
    J["Consumer with no consumer group, read_committed,<br/>reads every partition into an in-memory map"]
    K["Every 500 ms: the changed keys become one diff"]
    L["Server-Sent Events: snapshot first, then diffs"]
    N["History: avian.history is summed into DuckDB<br/>for the time slider"]
  end
  R["Clear (sent by the view): one transaction writes<br/>a clear marker into every partition of every<br/>raw topic, plus a record on avian.control"]
  M["Browser: EventSource updates the map and globe"]

  A --> B --> C --> D --> E --> F --> G --> H --> I --> J --> K --> L --> M
  I --> N
  R -.-> E
```

## 3. From file to browser, class by class

The path of one sightings file. Scenario runs in KAFKA mode skip the inbox: `ScenarioRunner`
sends each batch through `ScenarioOutput.send` and `ScenarioKafkaSender.send`, one transaction per
batch, straight into the same raw topics.

```mermaid
sequenceDiagram
  autonumber
  participant FI as FileIngester
  participant FP as FileProcessor
  participant SH as SightingsCsvHandler
  participant IP as IngestProducer
  participant IL as IngestLedger
  participant K1 as avian.sightings.raw
  participant SC as SightingCountProcessor
  participant HB as HistoryBuffer
  participant K3 as avian.history
  participant K2 as avian.sightings.agg
  participant AC as AggregateConsumer
  participant AV as AggregateView
  participant LU as LiveUpdates
  participant DB as DiffBuilder
  participant CL as StreamClients
  participant BR as useLiveState

  Note over FI: every pollIntervalMs (1 s)
  FI->>FI: pollSafely()
  FI->>FI: claimNew(s): atomic rename into processing/
  FI->>FP: process(s, claimed)
  FP->>IP: beginTransaction()
  loop each row, up to chunkSize
    FP->>SH: map(row, claimId, resetGen)
    SH-->>FP: MappedRow
    FP->>IP: send(record)
  end
  FP->>IP: sendLedger(entry)
  FP->>IP: commitTransaction()
  IP->>K1: records and ledger entry, committed together
  FP->>IL: put(entry)

  K1->>SC: process(msg)
  Note over SC: AbstractGenerationalCounter.process checks the generation, then calls count
  SC->>SC: count(record, event, gen, bucketMs)
  SC->>SC: forwardTotal(key, value, timestamp)
  SC->>HB: add(delta)
  Note over HB: a punctuator calls flush() every second
  HB->>K3: flush(): 10-second buckets
  SC->>K2: new total, in the same Streams transaction

  AC->>AC: run(): consumer.poll()
  AC->>AV: apply(topic, key, event)
  Note over AV: updates the map and marks the key as changed
  Note over LU: every broadcastIntervalMs (500 ms)
  LU->>LU: tick()
  LU->>AV: drainDirtyCells()
  LU->>DB: build(seq, status, changed, changedEffort, ...)
  DB-->>LU: Diff
  LU->>CL: broadcast("diff", diff)
  CL->>BR: SSE event "diff"
  Note over BR: es.addEventListener("diff") updates the maps, React redraws
```

## 4. Backend classes

The classes on that path, grouped by service, and how they relate. All counters share one base
class, which holds the generation and clear rules. HistoryStore stands alone: it reads avian.history
into DuckDB and answers the time slider.

```mermaid
classDiagram
  direction LR
  namespace ingest {
    class FileIngester {
      +start()
      -pollSafely()
      -claimNew(s)
      +currentResetId()
    }
    class FileProcessor {
      ~process(s, claimed)
      -sendChunk(...)
    }
    class SourceHandler {
      <<interface>>
      +validateHeader(header)
      +map(row, claimId, resetGen) MappedRow
      +perSpecies() boolean
    }
    class IngestProducer {
      ~beginTransaction()
      ~send(record)
      ~sendLedger(entry)
      ~commitTransaction()
    }
    class InboxResetHandler {
      +handleIfNeeded()
    }
    class ScenarioRunner {
      +startRun(req)
      +stopRun(reason)
      +status() ScenarioStatus
      -tick(mode)
    }
    class RunMeter {
      ~begin(startedAtMs)
      ~observe(atMs, waiting, sending)
      ~current(sendingMs) RunThroughput
    }
    class ScenarioOutput {
      ~send(mode, runId, b, gen) int
    }
  }
  namespace common {
    class ControlFollower {
      +start()
      +currentResetId()
      +chain() ResetChain
    }
    class ResetChain {
      +current() long
      +append(marker) ResetChain
      +accepts(gen, species) boolean
    }
    class ResetPublisher {
      +reset(retainSpecies) ResetMarker
    }
  }
  namespace aggregator {
    class AggregatorTopology {
      +build()$ Topology
    }
    class AbstractGenerationalCounter~V~ {
      <<abstract>>
      +process(msg)
      #count(msg, event, gen, bucketMs)*
      #carry(key, value, newGen, timestamp)*
      #forwardTotal(key, value, timestamp)
      #addHistory(delta)
      -reset(msg, marker)
    }
    class SightingCountProcessor
    class EffortCountProcessor
    class TrackProcessor
    class ZoneProcessor
    class HistoryBuffer {
      ~add(delta)
      ~flush()
    }
    class ClearsAhead {
      ~erases(partition, species, recordTimestamp) boolean
    }
  }
  namespace view {
    class ApiResource {
      +snapshot() Snapshot
      +stream(sink, sse)
      +reset(body) ResetMarker
    }
    class AggregateConsumer {
      -run()
    }
    class AggregateView {
      ~apply(topic, key, event)
      ~applyClears() ClearFilter
      +published(clear)
      +drainDirtyCells()
      +drainResetFlag()
    }
    class ViewClears {
      ~filter() ClearFilter
      ~latest() ResetMarker
    }
    class ClearFilter {
      ~shows(generation, species) boolean
    }
    class StampedMap~V~ {
      ~put(key, value, generation, filter)
      ~purge(filter) int
    }
    class LiveLayers {
      ~apply(topic, key, event, filter) boolean
      ~purge(filter) int
    }
    class LiveUpdates {
      +subscribe(sink, sse)
      +snapshot() Snapshot
      -tick()
    }
    class DiffBuilder {
      ~build(...) Diff
    }
    class StreamClients {
      ~broadcast(name, payload)
    }
    class HistoryStore {
      +mapAt(atMs, currentGeneration)
      +timeline(fromMs, toMs, points, fit)
      -ingest(records)
    }
  }

  FileIngester --> FileProcessor
  FileIngester --> InboxResetHandler
  FileIngester --> ControlFollower
  FileProcessor --> SourceHandler
  FileProcessor --> IngestProducer
  ScenarioRunner --> ScenarioOutput
  ScenarioRunner --> RunMeter
  ControlFollower --> ResetChain
  AggregatorTopology --> SightingCountProcessor
  AbstractGenerationalCounter <|-- SightingCountProcessor
  AbstractGenerationalCounter <|-- EffortCountProcessor
  AbstractGenerationalCounter <|-- TrackProcessor
  AbstractGenerationalCounter <|-- ZoneProcessor
  AbstractGenerationalCounter --> HistoryBuffer
  AbstractGenerationalCounter --> ResetChain
  AbstractGenerationalCounter --> ClearsAhead
  ClearsAhead --> ControlFollower
  ApiResource --> LiveUpdates
  ApiResource --> ResetPublisher
  AggregateConsumer --> AggregateView
  AggregateView --> LiveLayers
  AggregateView --> ViewClears
  AggregateView --> StampedMap
  LiveLayers --> StampedMap
  ViewClears --> ControlFollower
  ViewClears --> ClearFilter
  StampedMap --> ClearFilter
  LiveUpdates --> AggregateView
  LiveUpdates --> DiffBuilder
  LiveUpdates --> StreamClients
```

## 5. A clear, class by class

How the Clear button empties every view. A clear isn't a Kafka feature: it is an ordinary record,
the clear marker, written into every partition in one transaction. Each partition applies it when
the marker arrives, so "before" and "after" are decided by position in the partition, not by a
clock.

The map doesn't wait for that. Every total on an aggregate topic records the generation it was
counted in, so each view hides the totals the clear removes as soon as the clear is committed
(within half a second, on every view, for every partition at once). The partitions catch up in the
background, and anything from before the clear that they send meanwhile is ignored (ClearFilter).

```mermaid
sequenceDiagram
  autonumber
  participant BR as ClearDialog
  participant API as ApiResource
  participant RP as ResetPublisher
  participant K1 as raw topics
  participant KC as avian.control
  participant GC as AbstractGenerationalCounter
  participant K2 as aggregate topics
  participant AV as AggregateView
  participant LU as LiveUpdates
  participant CF as ControlFollower
  participant RH as InboxResetHandler

  BR->>API: POST /api/reset {"retainSpecies": [...]}
  API->>RP: reset(retainSpecies)
  RP->>K1: clear marker into every partition
  RP->>KC: clear record
  Note over RP,KC: one transaction: every partition gets the marker, or none does
  API->>AV: published(clear): this view applies it at once

  KC->>AV: the view's ControlFollower sees the committed clear
  LU->>AV: applyClears() on every tick (every 500 ms)
  Note over AV: ClearFilter.shows() decides by each total's generation:<br/>totals the clear removes are purged from every layer at once,<br/>and late ones from before the clear are ignored
  LU->>LU: broadcast a fresh "snapshot" to every browser

  KC->>GC: the aggregator's ControlFollower sees the committed clear
  Note over GC: until the marker arrives, ClearsAhead.erases() skips records<br/>the clear will erase (species it doesn't retain), so a backlog<br/>is read, not counted

  K1->>GC: process(msg) with the clear marker
  GC->>GC: reset(msg, marker)
  Note over GC: flushes old history buckets, then for each stored key:<br/>retained species: carry(...) into the new generation<br/>otherwise: delete it and forward a tombstone
  GC->>K2: tombstones, carried totals (stamped with the new generation), "partition cleared"

  K2->>AV: apply(topic, key, event)
  Note over AV: removes tombstoned keys and counts cleared partitions<br/>(the banner's "aggregators catching up")

  KC->>CF: run(): sees the new clear
  RH->>CF: currentResetId()
  RH->>RH: handleIfNeeded(): discard inbox files from before the clear
```
