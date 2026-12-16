# Glossary

The words the code and docs use. Each Kafka term comes first, then what it means in plain words.

## Kafka terms

- **Broker**: one Kafka server. The cluster has three; each topic partition is copied to all
  three, so losing one broker loses nothing.
- **Topic**: a named stream of records, such as `avian.sightings.raw`. Raw topics hold records as
  they arrive; aggregate topics (`.agg`) hold the current totals.
- **Record**: one message in a topic: a key, a value and a timestamp. A sighting, a checklist, a
  GPS fix, a planned route, a zone, a total, or a clear marker.
- **Key**: the part of a record that decides its partition. Records with the same key (the same
  hexagon, tagged bird or zone) always go to the same partition, in order.
- **Partition**: one of the 12 slices of a topic. Partitions are processed side by side, each by
  exactly one aggregator at a time, so two aggregators never update the same total.
- **Offset**: a record's position within its partition. A consumer commits offsets to remember
  how far it has read.
- **Producer / consumer**: a program that writes records / reads records.
- **Consumer group**: consumers sharing one group id split a topic's partitions between them. The
  view deliberately doesn't use one: every view instance reads every partition, so all views hold
  the same map.
- **Consumer lag**: records in a partition that a consumer hasn't processed yet. The page shows
  the aggregators' consumer lag on all four input topics (sightings, checklists, tracks, zones) as
  the "backlog", in messages.
- **Message**: one Kafka record the scenario player or the ingest service sends: a sighting,
  checklist, GPS fix, route or zone. The scenario panel's "This run" figures count messages; its
  "Right now" figures and the top bar count sightings.
- **Transaction**: several writes, to several partitions and topics, that become visible together
  or not at all. A reader using **read_committed** only sees committed transactions.
- **Transactional id / fencing**: a fixed name for a producer. When a producer starts with a name
  already in use, Kafka fences (shuts out) the older one and cancels its unfinished transaction.
- **Exactly once**: every record changes the totals exactly once, even if a service crashes and
  reads its input again. Kafka Streams does this with `exactly_once_v2`: reading, counting and
  writing are committed in one transaction.
- **Compacted topic**: a topic that keeps only the latest record per key, so it holds the current
  state rather than a full log.
- **Tombstone**: a record with a key and an empty value. It tells every reader that the key is gone,
  and lets compaction delete the key's older records.
- **Kafka Streams**: the library the aggregator is built on. A **task** processes one partition;
  a **processor** is the code that handles each record; a **sink** is an output topic.
- **State store**: a processor's local database (RocksDB on disk) holding the current totals. Each
  store is backed by a **changelog topic**, so it can be rebuilt on another instance.
- **Standby replica**: a warm copy of a state store kept on another aggregator instance, so it can
  take over a partition without rebuilding its totals.
- **Punctuator**: a timer inside Kafka Streams; the aggregator uses one to send history buckets
  once a second.
- **Schema Registry**: a server that stores each topic's record format (JSON Schema) and refuses
  changes that would break existing readers.

## Terms of this app

- **Clear**: emptying the shared map for everyone, from the Clear button or the scenario player's
  automatic clear (`autoReset` in the code). A clear can retain chosen species. In the code, a
  clear is a reset: `ResetMarker`, `resetGen`, `POST /api/reset`.
- **Clear marker**: an ordinary record (type `RESET`) written into every partition of every raw
  topic in one transaction, plus one record on `avian.control`. Each partition applies the clear
  when its marker arrives, so "before" and "after" are decided by position, not by a clock.
- **Generation**: the period between two clears, numbered by the clear's id (`resetGen`). Every
  record is stamped with the generation it was sent in, so a record from before a clear is
  recognised and thrown away even if it arrives late. Every total on an aggregate topic records the
  generation it was counted in (`generation`), so a view hides totals from before a clear as soon
  as the clear is committed, without waiting for each partition.
- **Retained species**: species a clear was told to keep (`retainSpecies`); their totals carry into
  the new generation instead of being removed.
- **Hexagon (H3 cell)**: one tile of the map grid (Uber H3, resolution 4, about 1,770 km²).
  Sightings and effort are counted per hexagon.
- **Effort**: birding checklists: how many and for how many minutes people looked. "Birds per hour
  of looking" divides birds by effort.
- **Bucket**: a 10-second slice of history, by arrival time. Buckets are sent to `avian.history` and
  summed by each view into DuckDB for the time slider.
- **Instance**: one running copy of a service. There can be several aggregator and view instances.
- **Aggregator / view / ingest**: the three services. Ingest reads the inbox and runs the scenario
  player; the aggregator counts; the view serves the page and pushes changes to every browser.
- **Snapshot / diff**: what the view sends a browser over Server-Sent Events: the whole map when it
  connects or after a clear (snapshot), then only what changed, every 500 ms (diffs).
- **Ledger**: the ingest service's record of how far it has sent each inbox file
  (`avian.ingest.ledger`), written in the same transaction as the file's records, so a file is
  never sent twice.
- **Oracle**: the expected totals (an answer key) worked out by the scenario player or the load
  generator from exactly what they sent, without Kafka. The tests compare every view with it.
- **Zone**: a flyway corridor, a nesting sanctuary or an avian-flu control zone, published by the
  scenario player. Zones are data like sightings and every clear removes them.
