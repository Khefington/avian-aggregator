# Test tools

How the app proves its goals, and how much it can take. Commands run from the repository root.

- `loadtest.py`: the acceptance tests, comparing every view instance with the oracle
- `dev-local.sh`: a multi-process Kafka cluster and the three services, without Docker

## Proving it works

The test oracle is independent of Kafka. The generator computes the expected count for every
(hexagon, species) pair straight from the rows it writes. `app/tools/loadtest.py` (standard-library
Python, so it runs on an air-gapped node) then polls **every** view replica until each one matches
*exactly*. A count above the expected value fails immediately, because duplicates or pre-clear
leakage can never fix themselves.

| Scenario | What it does | Fails if |
|---|---|---|
| `clean` | Clear, drop 30,000 sightings + 25 bad rows | any hexagon/species count is off, or it takes over 60 s |
| `chaos` | Same, then `kill -9` an aggregator mid-stream | any count is off after failover |
| `reset-midflight` | Drop a 200,000-row file and a small file, Clear once 2,000 of them are counted (so the big file is mid-flight), then drop a fresh 30,000-row file | the final map differs from the fresh file alone, or drifts in the 3 s after matching |
| `history` | Drop A, then B, Clear, then drop C; query the history map at each moment | the map at A, A+B, just before the Clear (archived) or after it (C only) is off by even one count |
| `scenario-tool` | Run the scenario player for 10 s in each mode | sightings, birds, checklists or minutes counted differ from what the player sent |
| `autoreset` | 11 scenario runs that Clear themselves halfway, with injected before-the-Clear data: both modes, with and without retained species, an aggregator `kill -9`'d 1 s after the Clear, plus `--autoreset-repeat` runs with random timing and random retained species | any replica differs from the player's expected map (cells, effort, every tag's fixes), the history at "now" differs from the live map, or the injected data was never seen being dropped |

All comparisons cover effort too: checklists and minutes per hexagon.

Results from the 0.5.0 run (with zones, planned routes and CPU/memory reporting, and the
oracle checking every zone, route start and track): a fresh 3-broker Kafka 4.3.2 cluster, 12
partitions, 2 aggregator replicas, 2 view replicas, everything on **one 2-vCPU VM**
(`app/tools/dev-local.sh test all --scenario-rate 3000`):

```
PASS clean: 30000 sightings, exact counts on every replica
  http://localhost:8081        exact match after  9.96s (deadline 60.0s)
PASS chaos: exact counts with an aggregator killed mid-stream
  http://localhost:8081        exact match after 25.30s (deadline 60.0s)
PASS reset-midflight: nothing sent before a reset is counted after it
  http://localhost:8081        exact match after  7.05s (deadline 60.0s)
  at A                             exact (1902 keys, archived=True)
  at A+B                           exact (3062 keys, archived=True)
  just before Clear (archived)     exact (3062 keys, archived=True)
  after Clear: C only              exact (1384 keys, archived=False)
PASS history: the map at every moment, across a Clear, matches exactly
  http://localhost:8081        exact match after  0.00s (deadline 60.0s)
  KAFKA  target 3000/s for 10s: sent 24533 sightings (2385/s achieved), counted 24533, exact, all counted 15.7s after start
  FILES  target 3000/s for 10s: sent 29943 sightings (2983/s achieved), counted 29943, exact, all counted 16.5s after start
PASS scenario-tool: direct-to-Kafka and files-to-inbox, map == sent, exactly
  http://localhost:8081        exact match after  0.00s (deadline 60.0s)
  case  mode   kept species                        at s   before    after   dropped  kept-old  result
  #1    KAFKA  (none: full Clear)                     8    25465    23986      1427         0  exact
  #2    KAFKA  American Robin, Northern Cardinal      8    25963    23604       976       419  exact
  #3    FILES  (none: full Clear)                     8    22996    23993         0         0  exact
  #4    FILES  Mallard                                8    22938    23968         0       435  exact
  #5*   KAFKA  American Robin                         8    25754    23914       867       211  exact
  #6    KAFKA  Florida Scrub-jay, Greater Roadrun     2     7849    41981      1390        15  exact
  #7    FILES  Snowy Egret                            7    19998    29137         0        37  exact
  #8    KAFKA  (none: full Clear)                     6    19742    30055      1404         0  exact
  #9    FILES  Northern Cardinal, Sandhill Crane,     2     5000    41982         0      1057  exact
  #10   KAFKA  Florida Scrub-jay, Painted Bunting     6    19831    29842      1365        41  exact
  #11   FILES  Common Loon, Greater Roadrunner, N     2     5000    38969       740      1078  exact
  (* = an aggregator replica was killed 1.0s after the Clear)
PASS autoreset: a Clear in the middle of a run leaks nothing, on every replica
  http://localhost:8081        exact match after  0.00s (deadline 60.0s)
```

"before" and "after" are sightings the player sent on each side of the Clear. "dropped" is
old-generation records the aggregators refused. "kept-old" is old-generation records of a kept
species that were still counted. In files mode the ingester removes most of them itself
(`droppedByReset`); the aggregators only see a chunk the ingester committed in the moment before it
noticed the Clear (run #11 here), and refuse its rows of species the Clear didn't keep.

On this 2-vCPU box the direct-to-Kafka player reached 2,385/s of its 3,000/s target: it shares two
cores with three brokers, four app replicas, the GPS tracks, zones and CPU sampling, and it records
what it actually sent, so the comparison is still exact. The clean 30,000-sighting run is counted
on every replica in 10 s.

(In reset-midflight, `discarded/` is empty when the ingester had already finished the pre-clear
files before the Clear; either way none of them is counted after it.)

The Ansible configuration was checked on a real **Docker 28.5.1** Swarm (static binaries from
download.docker.com) by running the real Ansible roles, and against Kafka itself:

| Check | Result |
|---|---|
| CPU/memory limits and reservations, read back with `docker service inspect` | Exactly as configured on all 8 services (e.g. brokers 768M / 1.5 CPU limit, 256M / 0.25 CPU reserved) |
| Extra broker settings (`kafka_broker_extra_config`) and I/O knobs | Reached each broker as the right `KAFKA_*` variables (`log.segment.bytes` → `KAFKA_LOG_SEGMENT_BYTES`, …) |
| A CPU limit above the node's cores | Swarm rejects the task: "range of CPUs is from 0.01 to 2.00, as there are only 2 CPUs available" (so CPU settings default to off) |
| Network quota, read back with `kafka-configs.sh --describe --entity-type clients --entity-default` | `producer_byte_rate=524288.0`; removed again when set to 0 |
| Network quota actually limiting | 10k/s scenario: 5,549/s with no quota, **1,676/s** with a 64 KiB/s producer quota |
| Raw topic retention 72 h | `retention.ms=259200000` on `avian.sightings.raw` |
| Wrong partition count | A service configured for 24 partitions against 12-partition topics exits in 5 s, naming `repartition.yml` |
| `repartition.yml` | Refuses without `-e confirm_wipe=yes`; with it, removes the stack, deletes the broker data and redeploys with the new count |
| Globe without a GPU (Playwright, Chromium with SwiftShader) | Renders in low profile automatically; full profile also works; picking, zone counts, no 404s or page errors; with WebGL disabled it explains how to enable it |

The page's meters were checked against independent numbers:

| Check | Result |
|---|---|
| Backlog vs `kafka-consumer-groups.sh --describe` (aggregators paused, 20,001 sightings sent) | 20,481 vs 20,481: identical. The extra 480 are transaction commit markers (40 transactions × 12 partitions); it drained to 0 with the count exact after resuming |
| Processed and sent readouts vs counted/sent totals over the same 40 s (5k/s) | 5,145 vs 5,078 and 4,924 vs 5,006 (within 2%), readout spread 5.6% |
| Browser network log, 25 s run, then a forced view restart | 1 `/api/stream` request before the restart; afterwards one refused attempt and one success, "reconnected 1×" shown |
| Overload at 20k/s for 30 s | Header: "7,617/s of 20,035/s sent · 38%", backlog 252k, "falling behind"; the run finished with no error |

Warm 30k runs take about 20 s. With the consumers paused, ingest alone moves 30,000 lines in
1.4 s. The extra time is CPU contention: nine JVMs and three brokers share two vCPUs.

Unit tests (`mvn verify`, also run inside the Docker build; 47 tests) cover CSV parsing and
rejection; the aggregation topology (counting, both clear rules, effort, history buckets across a
Clear, retained species, in-flight data of retained and cleared species, chained Clears, tracks); the
"what survives a Clear" rule on its own; the record schemas against real serialized records; the
simulated tags (same bird in every run, continuous paths); and the rate math.

---

### Clearing under load

The map clears as soon as the clear is committed: each view hides every total from before it, using
the generation each total was counted in (`ClearFilter`). The aggregator partitions then apply
their clear markers in the background; records ahead of a marker that the clear will erase are
skipped, not counted (`ClearsAhead`), and anything from before the clear they send meanwhile is
ignored by the views. Measured on the 2-vCPU dev cluster (2 aggregators, 2 views) right after a
45-second scenario at 4,000 sightings/s, more than this machine can count, with 110,000 records
waiting in Kafka:

| After Clear was pressed | |
|---|---|
| Map empty on the view that sent the clear | 0.2 s |
| Map empty on the other view | 0.6 s |
| All 48 aggregate partitions applied the clear | 5.2 s |

Nothing from before the clear reappeared on either view while the partitions caught up, and a
clear that retained two species showed exactly their earlier totals on both views throughout.

### How much data can it take?

Measured on the same single 2-vCPU VM (3 brokers, 2 aggregators, 1 view, all sharing two cores),
one file per run, with exact counts verified every time:

| Sightings in one burst | End-to-end, exact match | Throughput | Ingest alone |
|---|---|---|---|
| 30,000 | 7–20 s | 1.5k–4k/s | 1.4 s |
| 100,000 | 11.3 s | ~8,800/s | 6.3 s |
| 300,000 | 39 s | ~7,700/s | 24.9 s |
| 1,000,000 | 57.5 s | ~17,400/s | 38.8 s |

Bursts are not the same as a sustained rate: a burst is followed by idle time to catch up in.
**Sustained**, with the scenario player sending direct to Kafka for 60 s on the same 2-vCPU box
(3 brokers, 2 aggregators, 1 view, warm), measured with the view's meter and checked against
counted totals:

| Sending | Processed | Backlog | Verdict |
|---|---|---|---|
| 1,000/s | ~1,000/s | under 2k | keeps up |
| 3,000/s | ~3,000/s | 2k–5k (about 1 s) | keeps up |
| 5,000/s | ~5,080/s | 4k–8k (about 1–2 s) | keeps up |
| 20,000/s | ~7,600/s (38%) | grows ~12k/s | falls behind; drains after the run, counts still exact |

The scenario panel's **This run** section measures each run in messages of every kind (about 1.3
messages per sighting: checklists, GPS fixes, routes and zones on top): **Avg sent** is messages
sent ÷ sending time, **Avg processed** is messages processed ÷ the time from the start until the
last one was committed (`RunMeter`). Checked against the map's own totals, timed independently:

| Run (2 vCPU, everything on one machine) | Avg sent | Avg processed | Panel's processing time vs independent |
|---|---|---|---|
| Direct to Kafka, 6,000 sightings/s for 30 s | 6,717/s | 2,457/s (205,278 in 83.5 s) | +0.06 s (0.1%) |
| Files to inbox, 3,000 sightings/s for 20 s | 3,952/s | 3,190/s (79,290 in 24.9 s) | +0.14 s (0.6%) |

Every message sent was processed exactly once in both. On one machine the sender and the
aggregators share the CPUs: in the first run the aggregators processed about 500 messages/s while
sending and about 4,500/s once it stopped. CPU limits and reservations
([lab settings](../../infra/README.md#step-5-experiment-with-cpu-and-memory)) let you try other
splits.

So plan on about **5,000 sightings/s sustained on 2 vCPUs**. A 10-second burst
shows a much higher figure, but it measures catching up afterwards, not a sustained rate. On
**1 CPU** expect well under that, and a freshly started cluster processes slowly
for its first ~30 s (JIT warm-up), which is what the `lab.sh up` warm-up absorbs.

What limits it, and what doesn't:

- **The map's state doesn't grow with record count.** It's one entry per (hexagon, species). After
  1,000,000 sightings there were 23,784 entries. Process memory stayed flat: view ~280 MB,
  aggregator ~570 MB, broker ~510 MB. The browser snapshot was 2.7 MB.
- **Disk does grow:** about 350 bytes per sighting per broker (raw topic plus aggregate and
  changelog), at 7-day retention.

  | Sustained rate | Disk per broker per week |
  |---|---|
  | 100/s | ~21 GB |
  | 1,000/s | ~210 GB |

  Shorten `retention.ms` on the raw topic if that's too much.
- **CPU is the bottleneck,** mostly the brokers writing every record three times plus the
  exactly-once commits. On three real nodes, each broker gets its own machine, so expect several
  times the numbers above. Measure it there with the scenario player: raise the rate until the
  header says **falling behind**.
- **Scaling levers:** more aggregator replicas (up to 12, the partition count), more partitions
  (decide up front), and a longer `STREAMS_COMMIT_INTERVAL_MS`.
- **What would hurt:** hundreds of species, because the snapshot grows with (hexagon × species).
  The fix then is a server-side per-hexagon rollup for the "All species" view.

---

