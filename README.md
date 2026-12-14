# Avian Aggregator

A live bird-sighting heat map built on Kafka. Sightings, birding checklists and GPS fixes from
tagged birds arrive as files in an inbox (or from the built-in scenario player), are counted
exactly once per map hexagon and species, and are pushed to every open browser. Every browser sees
the same map, in 2D or on a 3D globe with migration tracks and zones. One button clears it for
everyone, optionally retaining chosen species, and a time slider goes back through the last 24 hours.

![Live map with the scenario player](docs/screenshot.png)

| Birds per hour of looking               | 3D globe and layers            | Clear, retaining species            | Before a clear, from history     |
| --------------------------------------- | ------------------------------ | ----------------------------------- | -------------------------------- |
| ![](docs/screenshot-birds-per-hour.png) | ![](docs/screenshot-globe.png) | ![](docs/screenshot-clear-keep.png) | ![](docs/screenshot-history.png) |

## What it demonstrates

| Goal                              | How                                                                                                       | Proof (`app/tools/loadtest.py`)                                                 |
| --------------------------------- | --------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------- |
| Exactly-once processing           | File ingest commits records and its ledger in one Kafka transaction; Kafka Streams runs `exactly_once_v2` | `chaos`: an aggregator is killed mid-stream and every total still matches       |
| 30,000+ records in under a minute | 12 partitions per topic, several aggregator instances, batched browser updates                            | `clean`: 30,000 sightings counted exactly on every view instance in about 10 s  |
| Shared state for all clients      | Every view instance reads every partition of the aggregate topics; browsers get a snapshot, then diffs    | Every test compares every view instance, not just one                           |
| Clearing the state                | A clear marker in every partition, in one transaction; records carry their generation                     | `reset-midflight`, `autoreset`: nothing sent before a clear is counted after it |
| Aggregation                       | Totals per hexagon and species, effort per hexagon, history in 10-second buckets                          | `history`, `scenario-tool`: the map matches the oracle at every point checked   |

## Where to go next

| To...                                                     | Read                                         |
| --------------------------------------------------------- | -------------------------------------------- |
| Run it on one machine, or install it air-gapped on RHEL   | [infra/README.md](infra/README.md)           |
| See how data flows, from the whole system down to methods | [docs/architecture.md](docs/architecture.md) |
| Look up a term (partition, generation, tombstone...)      | [docs/glossary.md](docs/glossary.md)         |
| Send files, call the HTTP API, or change the code         | [app/README.md](app/README.md)               |
| Run the acceptance tests, or see how much it can take     | [app/tools/README.md](app/tools/README.md)   |

Inside the code, every class starts with a comment saying what it does and why.

## Quick start

On a fresh Ubuntu (WSL) or Rocky/RHEL 8–9 machine with internet, 2 CPUs and 8 GB of RAM:

```bash
bash infra/scripts/lab.sh up
```

Then open `http://<machine>:8080`, start a scenario in the Scenario tab, and watch the map. The
full steps, including the air-gapped production install, are in [infra/README.md](infra/README.md).

## Stack

Java 21, Dropwizard 5, Kafka 4.3.2 (KRaft) and Kafka Streams, Uber H3, DuckDB, React 19 with
TypeScript and Vite, d3-geo, CesiumJS, Confluent Schema Registry, Kafbat UI, Docker Engine 28.5.1
(Swarm) on RHEL 8.10–9, Ansible.

## Known limits

- Producers write plain JSON. Schemas are registered and checked in tests, but the registry doesn't
  reject a bad record at send time.
- One ingest instance, because the inbox is a local folder. Claiming files is already safe for
  several instances sharing a folder.
- Each view keeps up to 24 hours of 10-second buckets on local disk, rebuilt from Kafka at startup.
  The worst case is roughly hexagons × species × 8,640 buckets.
- The 3D globe downloads about 1 MB (gzipped) the first time it is opened. Without a graphics card,
  Chrome needs `--enable-unsafe-swiftshader` for WebGL; the CPU-only globe needs no WebGL at all.
- The zones and the simulated data are fictional.
