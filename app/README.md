# The application

One Maven build: the Java services and the React UI. Commands run from the repository root. How the
pieces fit together is in [docs/architecture.md](../docs/architecture.md); each class describes
itself in its comment.

The layout of the repository is under [Developing](#developing).

## Using it

### Sending sightings and checklists

Write CSV files into `/srv/avian/inbox/sightings/` or `/srv/avian/inbox/checklists/` on the
ingest node. The best way is to write
to a temporary name and rename to `*.csv` when done. The ingester only picks up `*.csv` files that
have been unchanged for at least 1 s, which also covers writers that can't rename (Windows copies,
plain `scp`).

```csv
sighting_id,species,latitude,longitude,observed_at,count,observer_id,checklist_id
5f0c...,Northern Cardinal,39.10312,-84.51202,2026-11-02T14:03:00Z,2,obs-17,9a1e...
```

| Column | Required | Notes |
|---|---|---|
| `species` | yes | Normalized: `"  northern CARDINAL "` is counted as `Northern Cardinal` |
| `latitude`, `longitude` | yes | WGS84 decimal degrees |
| `count` | no | Birds in this sighting, default 1 |
| `observed_at` | no | ISO-8601, default ingest time |
| `sighting_id`, `observer_id`, `checklist_id` | no | Kept on the event; a stable id is derived when missing |

Checklists (`inbox/checklists/*.csv`), one row per birding session:

```csv
checklist_id,observer_id,latitude,longitude,started_at,duration_minutes
9a1e...,obs-17,39.10021,-84.51877,2026-11-02T13:20:00Z,75
```

| Column | Required | Notes |
|---|---|---|
| `latitude`, `longitude` | yes | Where the observer looked |
| `duration_minutes` | yes | 1 to 1,440 |
| `checklist_id`, `observer_id`, `started_at` | no | |

What happens to each file:

```
inbox/sightings/
  new.csv                         waiting
  processing/<instance>/...       claimed, being committed
  processed/new.csv               fully counted
  rejects/<claim>__new.csv.rejects.csv   line number and reason for each bad row
  failed/  (+ .error.txt)         unreadable, e.g. missing required columns
  discarded/  (+ .reason.txt)     thrown away because a Clear happened first
```

GPS telemetry goes into `/srv/avian/inbox/telemetry/` (a Movebank-style export works once its
columns are renamed):

```csv
tag_id,species,latitude,longitude,timestamp
TAG-0042,Sandhill Crane,41.01822,-98.94417,2026-11-19T05:12:00Z
```

| Column | Required | Notes |
|---|---|---|
| `tag_id` | yes | One tagged bird; up to 64 characters |
| `species` | yes | Normalized like sightings; decides whether a Clear keeps the track |
| `latitude`, `longitude` | yes | Anywhere on Earth (tagged birds leave the US) |
| `timestamp` | yes | ISO-8601 or epoch milliseconds; late fixes are inserted in time order |

Checklists are processed before sightings in each pass, so effort is never behind the sightings it
explains. **Adding another source** is one entry under `sources:` in `config/ingest.yml` plus a
`SourceHandler` for its file shape. Claiming, transactions, recovery and Clear handling are shared.

### Generating test data

```bash
docker run --rm -u 10001 -v /srv/avian/inbox:/data/inbox avian-aggregator/app:0.5.0 \
  loadgen --count 30000 --seed 42 --inbox /data/inbox --expected /data/inbox/_expected/seed42.json
```

The generator simulates birders: 70% of checklists near cities, durations from 15 minutes to a few
hours, and what's seen follows 18 species' ranges. It writes a checklists file and a sightings file
(exactly `--count` sightings plus 25 deliberately invalid rows), and the exact expected counts and
effort (the oracle) next to them. Use `--no-effort` for sightings only.

### HTTP API (view replicas, port 8080)

| Endpoint | |
|---|---|
| `GET /` | The UI |
| `GET /api/stream` | Server-Sent Events: `snapshot`, then `diff` events every 500 ms (including track changes), and a small `pipeline` event every second |
| `GET /api/snapshot` | The full state as JSON |
| `GET /api/stats` | Totals, how far the latest clear has got, which instance answered, `pipeline` (`processedPerSecond`, `backlog`) and `stream` (`clients`, `connects`, `drops`, `lastDropReason`) |
| `POST /api/reset` | Clear for everyone (no auth in this prototype, by design). Optional body `{"retainSpecies": ["Mallard"]}` keeps those species |
| `GET /api/zones` | The live zones as GeoJSON (empty after a Clear until something publishes more) |
| `GET /api/resources` | CPU and memory: app totals, machine totals (each machine once) and every instance's last sample |
| `GET /api/history/timeline?from=&to=&points=&fit=true` | Activity per step and Clear markers (epoch ms). With `fit`, `fromMs` starts just before the first activity or Clear in range (`requestedFromMs` keeps what was asked) |
| `GET /api/history/map?at=` | The map at that moment: cells, effort, `archived` flag |
| `GET /api/scenario`, `POST /api/scenario/start`, `POST /api/scenario/stop` | Scenario player (proxied to ingest). Start body: `{"mode":"KAFKA"\|"FILES","rate":5000,"durationSeconds":60}`, optional `"fixesPerSecond":24,"tags":24` (GPS, the defaults) and `"autoResetAtSeconds":30,"retainSpecies":[...],"stragglers":500`. Status includes `sentPerSecond` (sightings, 5 s average), `inboxWaitingFiles`, `sentFixes`, `autoReset`, and `messages`: the run's `sent` and `processed` messages of every kind with `sentPerSecond`, `processedPerSecond`, `processingMs`, `backlogAtStart` and `caughtUp` (averages final once true) |
| `GET /api/scenario/expected` | What the map must show once the run's data is processed (cells, effort, tracks), with `valid` |
| `GET /api/scenario/species` | Species the simulator produces |
| `GET /admin/healthcheck`, `/admin/metrics` | Dropwizard admin |

Ingest and aggregator replicas expose `GET /api/status` on their own port 8080 inside the overlay
network. For the aggregator it shows the owned partitions, the standby partitions,
`droppedPreReset` (old-generation records refused) and `retainedInFlight` (old-generation records of
a retained species that still counted).

---

## Developing

```bash
cd app
mvn verify                            # everything: UI (npm ci, lint, typecheck, build), Java, unit tests, house rules
tools/dev-local.sh up                 # a real 3-broker KRaft cluster from Maven jars, plus every service
                                      # UI on http://localhost:8081 and :8082
tools/dev-local.sh test               # all seven acceptance scenarios
tools/dev-local.sh down

# UI hot reload against a running view
cd ui && AVIAN_API=http://localhost:8081 npm run dev
```

Building needs Java 21, Maven 3.9 and **Node 22 on PATH**: the UI module runs `npm` itself and never
downloads Node, so an air-gapped build machine only needs a Maven and an npm mirror. `-DskipUi`
skips the npm steps; after changing `package-lock.json`, build once with `-Pnpm-install`.

```
app/                       what is built: one Maven build (pom.xml), one Docker image
  common/                  shared model, JSON, CSV parsers, H3, topics, Clear rules, simulator
  ingest/                  inbox and scenario player to Kafka
    inbox/                   claim, chunked transactions, Clear handling, file outcomes
    scenario/                the player: generator, Kafka sender, file writer, oracle, automatic clear
    api/                     REST resources
  aggregator/              Kafka Streams counting, Clear handling, history buffers
  view-api/                the view service; serves the UI
    live/                    the shared in-memory map, its Kafka reader, SSE broadcasting
    history/                 24 h of history in DuckDB: writer, queries
    payload/                 JSON shapes sent to browsers
    api/                     REST resources
  ui/                      React + TypeScript, a Maven module (jar of static files under /ui)
    src/app/                 the page: header, sidebar, banners, toolbar, species list
    src/data/                live stream, scenario and history hooks, aggregation, types
    src/map/                 the 2D map, timeline, color scale
    src/globe/               the 3D globe (WebGL, Cesium): one file per layer
    src/cpu/                 the CPU-only globe (2D canvas, no WebGL)
    src/panels/              scenario, layers and Clear panels
  loadgen/                 seeded generator that also writes the expected counts
  config/                  one YAML per service; every value overridable by environment variable
  docker/                  the image's entrypoint and health check
  tools/                   loadtest.py (acceptance tests), dev-local.sh (no-Docker dev cluster)
  checkstyle.xml           the house rules for Java (ui/.oxlintrc.json for TypeScript)
infra/                     what deploys it
  ansible/                 site.yml, loadtest.yml, teardown.yml, repartition.yml; roles
  swarm/                   stack.yml
  scripts/                 lab.sh (one-machine lab), build-bundle.sh (air-gap bundle)
docs/                      architecture diagrams, glossary, screenshots
```

**House rules** (checked by `mvn verify`): at most 200 lines per Java or TypeScript file; one Java
type per file, with no nested classes, records or enums; one React component per file. Split by
responsibility rather than by line count: if a file is long, it is usually doing two jobs.

---

