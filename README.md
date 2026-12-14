# Avian Aggregator

A bird-sighting heat map of the continental US built on Kafka. Sightings, observer checklists and
GPS fixes from tagged birds arrive as files in an inbox (or from the built-in scenario player),
stream through a 3-broker Kafka cluster exactly once, are counted per hexagon and species, and are
pushed live to every browser. Every browser sees the same map, in 2D or on a 3D globe with
migration tracks and translucent zones. One button clears it for everyone (optionally keeping some
species), and a timeline lets you scrub back through the last 24 hours.

| Goal | How | Proof |
|---|---|---|
| Process every message **exactly once** | Transactional file ingest (sightings + progress ledger in one Kafka transaction) and Kafka Streams `exactly_once_v2` | `loadtest.py chaos`: an aggregator is `kill -9`'d mid-stream and the counts still match exactly |
| **30,000+ messages in under a minute** | 12 partitions, 3 aggregator replicas, batched UI updates | `loadtest.py clean`: an exact match on every replica, timed against a 60 s deadline |
| **Shared state** for all clients | Every view replica reads the whole compacted aggregate topic; browsers get a snapshot, then diffs over SSE | The tests compare *every* replica, not just one |
| **Clear** the state | RESET markers written to all partitions in one transaction, plus reset generations | `loadtest.py reset-midflight`: nothing sent before Clear is ever counted after it |
| **Aggregate** the state | Counts per (H3 hexagon, species), plus observer effort per hexagon, giving "birds per hour of looking" | The oracle file holds the expected count for every hexagon, species and effort cell |
| **History** (24 h) | 10 s buckets by arrival time, written inside the same transactions; DuckDB in each view | `loadtest.py history`: the map at four moments, across a Clear, matches exactly |
| **Scenario player** in the UI | Rate-limited simulator, direct to Kafka or as files to the inbox | `loadtest.py scenario-tool`: what the map counted == what the player sent, in both modes |
| **Clear, keeping chosen species** | Each RESET marker lists the species it keeps; one rule decides what data stamped before a Clear may still count (`ResetChain`) | 8 rule tests + 8 topology tests; `autoreset` runs with kept species |
| **Auto-reset** mid-run, nothing leaking | The scenario player Clears by itself and deliberately sends data stamped before the Clear | `loadtest.py autoreset`: 11 runs (both modes, kept species, an aggregator killed during the Clear, random timing), exact on every replica |
| **3D globe** that runs without a GPU | CesiumJS engine, no imagery or terrain, redraws only on change, low-detail profile for software WebGL | Playwright under SwiftShader (software WebGL): renders, picks, no errors |
| **Migration tracks** | Simulated GPS tags along the four flyways; a third exactly-once source | `autoreset` and `clean` check every tag's fix count and newest fix |
| **Configuration in one place** | One Ansible block: CPU/memory limits and reservations, Kafka quotas, I/O, partitions, any broker setting, Schema Registry, web console | Applied on a real Docker 28.5.1 Swarm and read back with `docker service inspect`; quotas read back with Kafka's CLI and shown to throttle |

Stack: Java 21, Dropwizard 5.0.2, Kafka 4.3.2 (KRaft, no ZooKeeper), Kafka Streams, Uber H3,
DuckDB 2.0, React 19 + TypeScript + Vite, d3-geo, CesiumJS engine 1.147 (`@cesium/engine` 26.5),
Confluent Schema Registry 8.4.1, Kafbat UI 1.5.0, Docker Engine 28.5.1 (Swarm) on RHEL 8.10–9,
Ansible (ansible-core 2.16).

| Live map with the scenario player | Birds per hour of looking | Scrubbed back to before a Clear |
|---|---|---|
| ![](docs/screenshot.png) | ![](docs/screenshot-birds-per-hour.png) | ![](docs/screenshot-history.png) |

| 3D globe: tracks, flyways, control zones (software WebGL) | Clear, keeping chosen species |
|---|---|
| ![](docs/screenshot-globe.png) | ![](docs/screenshot-clear-keep.png) |

---

## Contents

1. [What changed in 0.5.0](#what-changed-in-050)
1. [Start here](#start-here): [A. Lab](#a-lab-one-fresh-machine-with-internet), [B. Production](#b-production-air-gapped-rhel-810--9x-3-nodes)
2. [How it works](#how-it-works)
3. [Using it](#using-it)
4. [Proving it works](#proving-it-works)
5. [Operating it](#operating-it)
6. [Developing](#developing)
7. [Configuration reference](#configuration-reference)
8. [Limits and next steps](#limits-and-next-steps)
9. [Glossary](#glossary): the words the code comments use

---

## What changed in 0.5.0

**A Clear now empties the whole map.** Zones (flyways, sanctuaries, avian-flu control zones) are
no longer a built-in file: the scenario player publishes them to Kafka as data, the aggregator keeps
them under the same exactly-once and Clear rules as everything else, and a Clear removes every one
of them (they have no species, so "keep species" never keeps a zone). After a Clear during a run,
the player publishes a fresh set: the four flyways, then a sanctuary or control zone every 5 s, up
to 12. History is unchanged: still kept across a Clear and marked archived.

**Tracks follow a planned route.** Each tagged bird gets a continent-spanning route (300–700 km
sideways sweeps along its flyway) published before its first fix. On the globe the route is a
dashed arc high above the ground, and the bird's progress is a solid line drawn over it. A route
lasts the scenario's duration; with "until stop" each leg lasts a random 20–59 s, alternating
north and south, and each new leg starts where the last ended. The aggregator keeps a track's first
point when it thins old points, so the line always starts where the bird started.

**Layout.** The side panel is on the left, with Birds / Scenario / Layers tabs (remembered per
browser). Globe layers have their own panel. "Expand" fills the window with the map (Esc returns);
the globe's frame can also be dragged taller from its corner. Hexagons are named by their center,
for example "38.90°N 77.04°W".

**Zones lie on the ground.** They are draped on the globe's surface (no more extruded blocks), and
hexagons now float 5 km up, tracks 15 km up and higher, so nothing intersects.

**CPU only rendering.** A web page cannot turn off the browser's hardware acceleration, so "CPU
only" in the Layers panel swaps the WebGL globe for a separate renderer: an orthographic globe drawn
on a 2D canvas by the CPU (drag to turn). It also works where WebGL is missing entirely, and the
"no WebGL" message offers it.

**CPU and memory in the header.** Every app service reports its own CPU and memory every 2 s (from
its container's cgroup, or the process outside a container) to `avian.metrics`; the view adds them
up and also shows each machine's totals, counting each machine once. Kafka's own share is in the
machine totals, not broken out. Detail per instance: `GET /api/resources` and the header tooltip.

**Topics, API, settings.** New topics `avian.zones.raw`, `avian.zones.agg` and `avian.metrics`,
created on start. `/api/zones` now serves the live zones; `ZONES_FILE` is gone. The scenario
player's defaults are 24 tagged birds and 24 fixes/s. Swarm passes `NODE_NAME` to each service.

**Upgrading from 0.4.1:** unzip 0.5.0 into a fresh folder and copy over only your
`infra/ansible/inventory.ini` and your own `group_vars` edits, then `bash infra/scripts/lab.sh up`
(lab) or rebuild the bundle (production). Existing data is kept; the new topics are created on
start.

## What changed in 0.4.1

No behavior changes: the same topics, state stores, JSON and API, so a running cluster upgrades in
place. This release reorganizes the code and fixes one deployment bug.

- **Two top-level folders, by purpose.** `app/` holds everything that is built: one Maven build
  with the Java services *and* the React UI as a Maven module, plus the service config, the
  Dockerfile and the dev and test tools. `infra/` holds everything that deploys it: Ansible, the
  Swarm stack, and the lab and bundle scripts. [Layout](#developing)
- **House rules, enforced by the build.** No Java or TypeScript file over 200 lines, and one type
  per file: one Java class, record, enum or interface (nothing nested), and one React component.
  Checkstyle and oxlint check this on every `mvn verify`, so it can't drift back. Large classes
  were split by responsibility, e.g. the inbox ingester into claim, transaction, Clear-handling
  and file-outcome classes.
- **Swarm survives an IP address change.** Swarm now listens on every address and advertises the
  current one, and the playbook repairs a swarm that a 0.4.0 install left stuck after an address
  change (it failed with "This node is already part of a swarm"). [Details](#operating-it)

### Upgrading from 0.4.0

Unzip 0.4.1 into a **fresh folder**: the old top-level `common/`, `ingest/`, `ansible/`,
`scripts/` and so on have moved, and leftovers next to the new layout would only confuse. The lab
then runs as `bash infra/scripts/lab.sh up` (it builds the 0.4.1 image and redeploys; Kafka data
and the map are kept). Production: build a new bundle and run `site.yml` as before.

## What changed in 0.4.0

- **Clear, keeping chosen species.** "Clear…" opens a picker. Kept species are untouched: their
  counts, history, tracks and any of their data still in flight carry on. Everything else, and all
  observer effort, is cleared. [How it works](#clear-keeping-chosen-species)
- **Auto-reset scenario.** The scenario player can Clear the map itself halfway through a run (with
  or without kept species) while deliberately sending data stamped before the Clear. A new
  acceptance test, `autoreset`, proves nothing leaks. [Details](#auto-reset)
- **3D globe** (2D/3D toggle) on the CesiumJS engine: hexagons, migration tracks and translucent
  zones. It needs no GPU on the server, and runs in browsers without a GPU through software WebGL,
  dropping to a low-detail profile on its own. [Details](#the-3d-globe)
- **GPS tracks:** a third source, telemetry from simulated tagged birds along the four flyways, in
  `inbox/telemetry/`. [Details](#gps-tracks)
- **Zones:** flyways, avian-flu control zones and nesting sanctuaries (fictional), from an editable
  GeoJSON file, each with a live sighting count.
- **One configuration block** for CPU/memory limits and reservations, Kafka network quotas, I/O
  settings, partitions, any broker property, Confluent Schema Registry and the Kafbat web console.
  [Reference](#configuration-reference)

### Upgrading from 0.3.x

The reset state changed shape (a chain of Clears instead of one number), so the aggregator keeps it
in new stores. After upgrading, **press Clear once**: until then, data stamped with a 0.3.x
generation isn't counted, and the aggregator log says so. `lab.sh up` does this as part of its
warm-up. Topics gain `avian.tracks.raw` and `avian.tracks.agg`; they are created on start.

## What changed in 0.3.1

- **Scenario player no longer stops with `Illegal Capacity`.** Its rate limiter used the wall
  clock; a 1 ms backwards step (routine on WSL2 and VMs) made the send count negative. It now uses
  a monotonic clock and can't go below zero (`TokenBucket`, with tests that step the clock back).
- **Header shows Processed and Backlog** in place of the jumpy "Ingest rate". Processed is measured
  on the server once a second over 5 s; while a scenario runs it reads "of X/s sent · N%". Backlog
  is the aggregator's Kafka consumer lag, the same number `kafka-consumer-groups.sh` reports, and
  the header says **falling behind** when it keeps growing.
- **Timeline fits the activity** in the chosen range, with time ticks: a few minutes of data now
  fills the width at 10 s resolution instead of sitting in the last sliver of a mostly empty hour.
- **Live stream is observable:** `GET /api/stats` counts connects and drops with the last drop
  reason, the server sets a 2 s reconnect delay, and the header shows "reconnected N×" if this tab's
  stream ever dropped.
- Ingest gets an explicit heap (`-XX:MaxRAMPercentage=50`); it had Java's default 25%.

## Upgrading from Birdwatch (0.1.x)

The project was renamed to Avian Aggregator in 0.2.0: new image (`avian-aggregator/app`), stack
(`avian`), topics (`avian.*`), paths (`/srv/avian`, `/opt/avian`) and Ansible names (`avian_*`).
On the lab, `bash infra/scripts/lab.sh up` removes the old `birdwatch` stack and its node labels before
deploying. The old data in `/srv/birdwatch` is left alone; delete it when you like.

## Start here

Pick the row that matches what you have. Both paths begin with nothing installed.

| You have | Path | Time |
|---|---|---|
| One fresh machine **with internet**: a WSL (Ubuntu) install or a Rocky/RHEL 8–9 VM | [A. Lab](#a-lab-one-fresh-machine-with-internet) | about 20 min, mostly the first image build |
| **Air-gapped** RHEL 8.10–9.x production nodes | [B. Production](#b-production-air-gapped-rhel-810--9x-3-nodes). Do A first: the lab machine builds the offline bundle | about 30 min |
| You want to change the code | [Developing](#developing) | |

---

### A. Lab: one fresh machine with internet

**You need:** 2 CPUs (1 works but is slower), 8 GB+ RAM, 20 GB free disk, internet access, and a user
that can `sudo`. **You don't need** Docker, Ansible, Java or Node: the script installs or builds
everything.

#### Step 1. Get a Linux shell

<details open><summary><b>WSL (Windows)</b></summary>

In **PowerShell as Administrator**:

```powershell
wsl --install -d Ubuntu-24.04
```

Reboot if asked, then open **Ubuntu 24.04** from the Start menu and create your Linux user.
Optionally, give WSL more room by creating `%UserProfile%\.wslconfig`, then running `wsl --shutdown`:

```ini
[wsl2]
memory=12GB
processors=2
```

If Docker Desktop is installed, open its Settings → Resources → WSL integration and **turn it off
for this distro**. The lab installs its own Docker Engine inside Ubuntu.
</details>

<details open><summary><b>Rocky 9 / RHEL VM</b></summary>

A minimal install is fine. In the VM, find its IP with `ip -4 addr` and check you can log in from
Windows with `ssh <user>@<vm-ip>`.
</details>

#### Step 2. Copy the project in

Download `avian-<version>.zip` (from this chat) to your Windows **Downloads** folder, then:

| Machine | Command |
|---|---|
| WSL, in the Ubuntu shell | `cp /mnt/c/Users/<WindowsUser>/Downloads/avian-aggregator-*.zip ~/` |
| Rocky VM, in **Windows PowerShell** | `scp $HOME\Downloads\avian-aggregator-*.zip <user>@<vm-ip>:~/` |

Then, in the Linux shell (Python is already there; no `unzip` needed):

```bash
cd ~ && python3 -m zipfile -e avian-aggregator-*.zip . && cd avian-aggregator
```

#### Step 3. Run it

```bash
bash infra/scripts/lab.sh up
```

**WSL only, first run:** the script turns on systemd (Docker needs it) and stops. Run
`wsl --shutdown` in PowerShell, reopen Ubuntu, `cd ~/avian-aggregator`, and run the same command again.

What it does. Every step is skipped when it's already done, so re-running is safe:

| Step | What happens |
|---|---|
| checks | OS, sudo, CPU/RAM, internet |
| 1/6 base packages | `python3.12` (Rocky/RHEL) or `python3-venv` (Ubuntu), git, curl |
| 2/6 Ansible | ansible-core 2.16 in `./.venv-ansible`, without touching system Python |
| 3/6 Docker Engine | Docker CE from Docker's repo, using the same Ansible role production uses. On Rocky/RHEL it removes podman first. Adds you to the `docker` group. |
| 4/6 images | builds `avian-aggregator/app:0.5.0` (one Maven build: UI, unit tests, house rules) and pulls `apache/kafka:4.3.2` |
| 5/6 deploy | Ansible creates a one-node Swarm, labels, folders and the stack, then waits until the app answers |
| warm-up | 15 s of simulated data, wait for it to drain, Clear, wait for the Clear |
| 6/6 ready | prints the URL |

#### Step 4. Look at it and prove it

- Open **http://localhost:8080**. From Windows that works for WSL; for the VM use
  `http://<vm-ip>:8080`. "3D globe" switches to the globe; **http://localhost:8088** is the Kafka
  web console (topics, messages, consumer lag, schemas).
- Run the acceptance tests. Each line should say `PASS`:

  ```bash
  bash infra/scripts/lab.sh test
  ```

- Send your own batch of 30,000 sightings and watch the map fill:

  ```bash
  sudo docker run --rm -u 10001 -v /srv/avian/inbox:/data/inbox avian-aggregator/app:0.5.0 \
    loadgen --count 30000 --seed 7 --inbox /data/inbox --expected /data/inbox/_expected/seed7.json
  ```

- Stop it with `bash infra/scripts/lab.sh down`, which keeps the data. `bash infra/scripts/lab.sh down --wipe`
  deletes the data too.

The lab runs all three Kafka brokers on one machine with a smaller memory profile (about 6 GB of
container limits including Schema Registry and the web console, 2 aggregators, 1 view). Measured with 0.3.0 pinned to a **single CPU**, the 30k
test took 24–43 s once warm (30 s on the latest run). With no warm-up, the first run after a cold
start took 99 s, almost all of it JIT compilation across seven JVMs (the three brokers alone use
~55% of the core). So `lab.sh up` ends with a 15-second warm-up scenario at 1,000/s. It waits for
that backlog to drain, then Clears, and waits for the Clear to finish (about 90 s in total on one
core). After that, the first timed run took 65 s and the next one 30 s. **One CPU does not meet the
one-minute target on the first run, even after the warm-up; two CPUs do.** Use `WARMUP=0` to skip
the warm-up. With 2 CPUs the cold run takes 34–40 s and warm runs about 20 s.

#### If something goes wrong

| Symptom | Fix |
|---|---|
| `Can't reach https://download.docker.com` | Behind a proxy: `export HTTPS_PROXY=http://proxy:port` (and `HTTP_PROXY`), then re-run. |
| `Couldn't install python3.12 or python3.11` | The VM has no AppStream repo enabled: `sudo dnf config-manager --set-enabled appstream` |
| Step 3 fails on Ubuntu with a held/conflicting `docker.io` | Remove the distro packages: `sudo apt-get remove docker.io containerd runc`, then re-run |
| Ready never comes (step 5 times out) | `sudo docker service ls` shows which service isn't `N/N`; `sudo docker service logs avian_<name>` shows why |
| Port 8080 already in use | Add `avian_http_port=8090` under `[swarm:vars]` in `infra/ansible/inventory.lab-local.ini`, then re-run `up` |
| Header says "reconnected N×", or the browser shows many `stream` requests | `curl -s localhost:8080/api/stats` → `stream.lastDropReason` says why. `sudo docker service ps avian_view avian_ingest` shows whether Swarm restarted a service (e.g. a failed health check under heavy load) |
| Backlog keeps growing ("falling behind") | The scenario rate is above what this machine sustains; lower it. See [How much data can it take?](#how-much-data-can-it-take) |

---

### B. Production: air-gapped RHEL 8.10 – 9.x, 3 nodes

The production nodes never touch the internet. Everything they need travels in one file that the
**lab machine from path A** builds.

**The nodes need:** RHEL 8.10–9.x registered to your internal BaseOS/AppStream repos (Satellite or
mirror; Docker's `container-selinux` dependency comes from there), a user with SSH and sudo, and
these ports open between them: 2377/tcp, 7946/tcp+udp, 4789/udp, plus 8080/tcp for browsers.
Ansible opens them in firewalld for you. Recommended size is 4 vCPU and 8 GB RAM each.

#### Step 1. Build the bundle (on the lab machine)

```bash
cd ~/avian-aggregator && bash infra/scripts/lab.sh bundle
```

This produces `dist/avian-aggregator-bundle-0.5.0.tar.gz` (and a `.sha256`) containing:

- both images as tarballs
- the Ansible playbooks
- ansible-core 2.16 wheels for Python 3.12
- Docker CE rpms for EL8 and EL9
- the test tools

Move it into the air-gapped network the way your site allows.

#### Step 2. Set up the control machine (any one of the three nodes works)

```bash
tar xzf avian-aggregator-bundle-0.5.0.tar.gz && cd avian-aggregator-bundle-0.5.0
sudo dnf install -y python3.12                      # from your AppStream mirror
python3.12 -m venv ~/ansible-venv
~/ansible-venv/bin/pip install --no-index --find-links offline/ansible-wheels "ansible-core>=2.16,<2.17"
source ~/ansible-venv/bin/activate                  # puts ansible-playbook on PATH
cd ansible
```

(If your mirror already provides it, `sudo dnf install ansible-core` gives the same 2.16 without
the venv.)

#### Step 3. Describe the cluster

```bash
cp inventory.example.ini inventory.ini
vi inventory.ini      # node names, IPs, ansible_user; broker 1/2/3 per node; avian_ingest=true on one
python3 -c "import base64,uuid;print(base64.urlsafe_b64encode(uuid.uuid4().bytes).decode()[:22])"
vi group_vars/all.yml # uncomment kafka_cluster_id and paste the value above
ssh-copy-id <user>@<each node>      # if you don't already have key-based SSH
ansible -m ping swarm               # every node answers "pong"
```

#### Step 4. Deploy and prove it

```bash
ansible-playbook site.yml -e docker_install_method=packages
ansible-playbook loadtest.yml
```

`docker_install_method=packages` installs Docker from the rpms in the bundle. Use `repo` (with
`docker_rhel_repo_url` pointing at a mirror) if your site mirrors Docker's repo, or `preinstalled`
if Docker is already there. Open `http://<any-node>:8080/`; Swarm's routing mesh answers on every
node.

`site.yml` is idempotent, so you can re-run it any time. In order, it:

1. installs Docker Engine on each node (removing podman/buildah/runc first on RHEL)
2. opens the firewall ports, initializes the Swarm on the first node and joins the other two as managers
3. labels nodes for placement (`avian.kafka-N`, `avian.ingest`)
4. creates `/srv/avian/kafka-N` (owned by uid 1000) and `/srv/avian/inbox` (owned by uid 10001), labelled `container_file_t` for SELinux
5. copies the image tarballs to nodes that don't have the images yet and runs `docker load`
6. deploys the stack with `--resolve-image never`, so nothing is pulled
7. waits until `GET /api/stats` reports `caughtUp: true`, then prints the URL

#### RHEL 8 and 9 notes

- **Use ansible-core 2.16.** RHEL 8's system Python is 3.6, and the dnf bindings exist only for
  that interpreter. ansible-core 2.17 and later can't run modules on Python 3.6, so `dnf` tasks
  fail. 2.16 is also what RHEL 8.10 and 9 ship (`dnf install ansible-core` from your AppStream
  mirror), so on a RHEL control machine that's the easiest route. No `ansible_python_interpreter`
  setting is needed: discovery picks `/usr/libexec/platform-python` on RHEL 8.
- **podman conflicts with Docker CE.** RHEL's `podman`, `buildah` and `runc` conflict with
  `containerd.io`. The `repo` and `packages` install methods remove them first. Set
  `docker_remove_conflicting: false` if you'd rather handle that yourself.
- **container-selinux** (and a few OS libraries) are Docker CE dependencies that come from your
  RHEL AppStream/BaseOS repos, not from the bundle. Bundling them could drag in versions that don't
  match your nodes.
- **SELinux stays enforcing.** Ansible gives the bind-mounted data directories the
  `container_file_t` type. If you drop files into the inbox with `mv` from elsewhere, they keep their
  old label. Use `cp`, or run `restorecon`/`chcon -t container_file_t` on them, if Docker's SELinux
  support is turned on.
- **firewalld:** Ansible adds the Swarm ports and reloads firewalld.
- **Docker Engine 28.5.1 is pinned** (`docker_version` in `roles/docker_engine/defaults`). The `repo`
  and `packages` methods install exactly that version, and on Ubuntu Ansible also holds it.
  Preinstalled engines are reported, with a warning if they differ; set `docker_require_version:
  true` to fail instead. Docker 28 needs the `ip_set` kernel module for port publishing, so Ansible
  loads it now and at boot. Note that **28.5.2 is the last 28.x patch**, and the 28 line no longer
  gets security fixes. Moving to 28.5.2 is a one-variable change.

#### Without Ansible (manual equivalent)

```bash
# node1
docker swarm init --advertise-addr <node1-ip>
docker swarm join-token manager            # run the printed command on node2 and node3
docker node update --label-add avian.kafka-1=true --label-add avian.ingest=true <node1>
docker node update --label-add avian.kafka-2=true <node2>
docker node update --label-add avian.kafka-3=true <node3>

# every node
sudo dnf install -y offline/docker-packages/el$(rpm -E %rhel)/*.rpm && sudo systemctl enable --now docker
gunzip -c images/avian-aggregator-app-0.5.0.tar.gz | docker load
gunzip -c images/apache_kafka_4.3.2.tar.gz | docker load
sudo install -d -o 1000 -g 1000 /srv/avian/kafka-<N>             # the broker id pinned to this node
sudo install -d -o 10001 -g 10001 /srv/avian/inbox/sightings      # ingest node only

# node1
KAFKA_CLUSTER_ID=<generated id> docker stack deploy --resolve-image never -c swarm/stack.yml avian
```

That plain `stack.yml` runs the core services with memory limits only. Schema Registry, the web
console, CPU settings and extra broker settings come from the `stack.extra.yml` Ansible renders;
to use one by hand, add `-c stack.extra.yml` to the deploy.

---

## How it works

```mermaid
flowchart LR
  F[/"inbox/sightings + inbox/checklists"/] --> I[ingest<br/>files + scenario player]
  I -- "txn: data + ledger" --> R[(sightings.raw / effort.raw<br/>12 partitions each)]
  V1 -- "txn: RESET to every raw partition + control" --> R
  R --> A1[aggregator] & A2[aggregator] & A3[aggregator]
  A1 & A2 & A3 -- "exactly_once_v2" --> G[(sightings.agg / effort.agg<br/>compacted)]
  A1 & A2 & A3 -- "10 s bucket deltas" --> H[(history<br/>25 h)]
  G --> V1[view replica 1] & V2[view replica 2]
  H --> V1 & V2
  V1 & V2 -- "SSE + history API" --> B((browsers))
  C[(control<br/>latest reset)] --> I
```

| Topic | Partitions | Policy | Key | Contents |
|---|---|---|---|---|
| `avian.sightings.raw` | 12 | delete, 7 days | `h3cell\|species` | Sightings and RESET markers |
| `avian.sightings.agg` | 12 | compact | `h3cell\|species` | Latest count per key; tombstones after a reset |
| `avian.ingest.ledger` | 1 | compact | claim id | How far each file is committed |
| `avian.control` | 1 | compact | `reset` | The latest reset |
| `avian.effort.raw` | 12 | delete, 7 days | `h3cell` | Checklists (observer effort) and RESET markers |
| `avian.effort.agg` | 12 | compact | `h3cell` | Latest effort per hexagon: checklists, minutes |
| `avian.history` | 12 | delete, 25 h | `gen\|bucket\|cell\|species` | 10 s bucket deltas and Clear markers |
| `avian.tracks.raw` | 12 | delete, 7 days | tag id | GPS fixes, planned routes and RESET markers |
| `avian.tracks.agg` | 12 | compact | tag id | Latest track per bird: route, recent fixes, fix count |
| `avian.zones.raw` | 12 | delete, 7 days | zone id | Published zones and RESET markers |
| `avian.zones.agg` | 12 | compact | zone id | Latest of each zone; tombstones after a Clear |
| `avian.metrics` | 1 | compact + delete, 1 h | `service/instance` | CPU and memory samples, every 2 s |

Every topic has replication factor 3 with `min.insync.replicas=2`, so any one broker can be down
and writes, including transactions, keep working.

### Partitions and keys

A topic is split into **partitions**, which are independent ordered logs spread across the brokers.
When a producer sends a record, Kafka hashes the record's **key** to choose its partition, so the
same key always lands on the same partition. Within a consumer group, each partition is read by
exactly one member at a time.

That's the whole scaling story:

- With **1 partition** (the project you saw before), only one consumer can ever do work. Adding
  instances adds idle standbys, not throughput.
- With **12 partitions**, up to 12 aggregator instances split the work. Run 3 and each owns 4. Run 4
  and each owns 3. `GET /api/status` on an aggregator shows which partitions it owns.
- Because the key is `h3cell|species`, **every record that feeds one number on the map goes to
  the same partition**, so exactly one aggregator owns that number. No locks, and no two instances
  fighting over a count.
- Putting the H3 cell first in the key spreads a very common species (the American Robin is
  everywhere) across all partitions instead of overloading one.
- **Choose the partition count up front.** Adding partitions later changes which partition a key
  hashes to, which would split existing counts. The apps warn at startup if the topic doesn't
  match the config.

### Exactly once

The guarantee covers ingest and processing: each sighting in a file affects the aggregate exactly
once, even across crashes.

1. **Claim.** The ingester claims a file with an atomic rename into `processing/<instance>/`. Only one
   replica can win the rename.
2. **Commit in chunks.** Every 5,000 lines it opens a Kafka transaction, sends the sightings *and* a
   ledger record saying "lines 1..N of claim X are done", and commits. Both become visible, or
   neither does.
3. **Recover.** After a crash the file is still in `processing/`. On restart the ledger says where
   to resume. The producer's stable `transactional.id` makes Kafka abort the dead instance's open
   transaction and fence any zombie copy.
4. **Count.** The aggregator runs Kafka Streams with `processing.guarantee=exactly_once_v2`. Each
   record's state-store update, its output record and the input offset commit are one transaction.
   A killed replica's uncommitted work is aborted and redone by whichever replica takes over its
   partitions.
5. **Read committed.** The view replicas read with `isolation.level=read_committed`, so aborted
   output never reaches a browser.

### Shared state

Each aggregator holds only its own partitions' counts. Rather than querying every aggregator, each
**view replica reads all 12 partitions of the compacted aggregate topic** and holds the full map in
memory. Every replica converges on identical state, so a browser gets the same map whichever replica
the Swarm load balancer picks, and no sticky sessions are needed. A browser receives a full
snapshot on connect, then a diff every 500 ms. Diffs carry absolute values, not increments, so a
missed or repeated diff can't corrupt anything.

### Clear (reset)

Clear returns the app to "no sightings reported", as if it were starting for the first time. Any
data sent before the reset is treated as unusable.

- **The cut is a position in the log, not a clock.** `POST /api/reset` writes a RESET marker into
  *all 12 partitions* of the raw topic, plus the control record, in **one transaction**. When an
  aggregator reaches the marker in a partition, everything before it in that partition has been
  counted. It then deletes those counts (emitting tombstones) and starts from zero. The reset id is
  the request timestamp, which is handy for humans, but correctness never depends on clocks.
  Three nodes' clocks drift; log positions don't.
- **Late data is rejected by generation.** Each sighting carries the reset generation its file was
  claimed under. An aggregator counts a sighting only if that generation matches the last reset it
  processed. This catches a chunk of a big file that committed just *after* the marker.
- **Files still waiting are discarded.** When the ingester sees a reset, it stops the file it is in
  the middle of at the next chunk boundary, and moves that file plus every file already waiting in
  the inbox to `discarded/`, with a `.reason.txt` next to each.
- The UI shows "Clearing: n of 12 partitions done" until every partition has applied the reset.

#### Clear, keeping chosen species

`POST /api/reset` takes an optional body, `{"retainSpecies": ["Mallard", "Sandhill Crane"]}`. The
RESET marker carries the list. One rule, in one class (`ResetChain`), is used by the aggregator, the
ingester and the scenario player alike:

> Data stamped with generation *g* still counts only if its species is kept by **every** Clear
> since *g*. A full Clear in between drops it. Observer effort has no species, so it never survives.

- **Aggregator:** at the marker, kept keys stay (their counts and tracks carry into the new
  generation); everything else is tombstoned. A late record stamped before the Clear is counted if
  the rule keeps its species, and dropped otherwise. Each counter keeps the whole chain of Clears
  (last 500) in a changelogged store.
- **Ingester:** files claimed or waiting when a Clear arrives aren't discarded whole. They finish
  under their old generation with only the kept species' rows sent, and the other rows are counted
  as `droppedByReset`. Checklist files are always discarded.
- **History:** the Clear writes a CARRY record per kept key, so scrubbing to any moment after it
  shows the kept species. Scrubbing back past it still shows the old map, archived.
- **Birds per hour:** effort restarts at a Clear, so a kept species' rate uses only birds counted
  since that Clear (`birdsSinceClear`), never its carried-over total.
- The control topic now keeps one record per Clear (key `reset|<id>`), so the whole chain survives
  compaction.

#### Auto-reset

`POST /api/scenario/start` with `"autoResetAtSeconds": 30, "retainSpecies": [...]` (or the panel's
*Auto-Clear halfway* box) makes the player Clear the map itself mid-run. Around the Clear it sends
data that must not survive it, unless its species is kept:

| Mode | Injected before-the-Clear data |
|---|---|
| Direct to Kafka | A transaction left open across the Clear: its records sit before the marker in the log but commit after it. Then a batch stamped with the old generation, sent after the Clear ("late stragglers"). |
| Files to inbox | A file trio (sightings, checklists, telemetry) written just before the Clear. The player writes nothing more until the ingester has handled the Clear. |

The player records every row it sends, split at the Clear. `GET /api/scenario/expected` returns what
the map must show at the end: everything sent after the Clear, plus every row of a kept species,
plus effort from after the Clear only. Any other Clear during the run marks this expected map
invalid.

### Aggregation

Coordinates are snapped to **H3 hexagons** at resolution 4 (about 1,770 km² each, roughly 4,500
across the lower 48). Counts are kept per (hexagon, species): `sightings` (reports) and `birds`
(sum of the `count` column, so a flock of 40 cranes is 1 sighting and 40 birds). The UI sums across
species or filters to one, and switches between the two measures.

### Observer effort: birds per hour of looking

Raw sighting counts mostly show where people go birding: every city lights up. Each **checklist**
says "this observer looked for birds here for N minutes". Effort is summed per hexagon, with the
same exactly-once and Clear rules as sightings, and the **Birds / hour** metric divides birds counted
by hours of looking. That is how eBird corrects the same bias. Hexagons with less than 30 minutes
of effort are left blank because the rate would be noise. The data generator deliberately puts 70%
of observers near cities, so switching between **Sightings** and **Birds / hour** shows the
correction directly.

### History (24 hours, by arrival time)

Each aggregator adds every count to a pending 10-second bucket and, once a second, forwards the
bucket deltas to `avian.history`. That happens inside the same exactly-once transaction as the
counts, and the pending store is changelogged, so a crash can neither lose nor double a delta.
History records go to the same partition number as their input, so each commit stays narrow. Every
view replica sums the deltas into an embedded **DuckDB** database (rebuilt from the topic at
startup), so "the map at 9:15 pm" is one SQL query:

- **Arrival time:** the bucket is the time the data entered Kafka, so the scrubber shows the map as
  it looked on screen at that moment.
- **Clear doesn't erase history.** A Clear starts a new *generation* and leaves a marker on the
  timeline. Scrubbing to before it shows that generation's map, marked **archived**.
- **Retention:** 24 hours in the database (`HISTORY_RETENTION_HOURS`); the topic keeps 25.
- **The axis fits the activity.** Whatever range you pick (15 min to 24 h), the timeline starts just
  before the first activity or Clear in it, so short sessions fill the width. Buckets are 10 s, the
  finest it can show; the note under the chart says when the axis was narrowed.

### Scenario player

The panel on the right plays the same seeded birding simulation the test generator uses, at a
rate you choose, in one of two ways:

| Mode | Path | What you'll see |
|---|---|---|
| **Direct to Kafka** | The ingest service sends a transaction every 100 ms, stamped with the current reset generation | Lowest latency; the counted rate tracks the sent rate |
| **Files to inbox** | A checklist file and a sightings file land in the inbox every second and take the normal file path | A few seconds of extra delay (settle time, claim, chunked commits) and a stepped counted rate |

Readouts show target, sent per second and processed per second (both 5-second averages, measured,
so overload shows as sent < target or processed < sent), the backlog in Kafka and, in files mode,
files still waiting in the inbox. The header shows the same processed/sent pair and flags
**falling behind** when the backlog has grown by more than 1,000 over the last ~10 s. A Clear during a run is fine: the player picks
up the new generation. Max 50,000 sightings/s.

### GPS tracks

A third source: telemetry from tagged birds, one row per GPS fix, keyed by tag id. All of a bird's
fixes land on one partition, in order. The aggregator keeps up to 120 points per tag (thinning older
ones, always keeping the first) plus a count of every fix, in the compacted `avian.tracks.agg`, under the same exactly-once and Clear rules. A
tag's species decides whether a Clear keeps its track.

Each tag has a fixed identity (species, flyway) and flies planned routes: a `ROUTE` record with the
whole path is sent before the leg's first fix, and the fixes then move along it. A route lasts the
scenario's duration; with "until stop", legs last a random 20–59 s and alternate direction.

### The 3D globe

The 2D/3D toggle loads the globe on demand (one 1.07 MB gzipped chunk, cached afterwards). It is
deliberately bare:

- **No imagery, terrain, sky, sun, moon, fog or Cesium ion.** The globe is a solid color with
  coastlines and state lines (Natural Earth and US Atlas, bundled), so nothing is fetched from the
  internet.
- **It draws only when something changes** (request-render mode). An idle globe uses no CPU.
- **Heavy layers are single draw calls:** every hexagon is one Primitive, built without web
  workers; tracks are dashed route arcs plus solid progress lines and one point collection; zones are
  ground primitives draped on the surface.
- **Software rendering is detected** from the WebGL renderer name (SwiftShader, llvmpipe, WARP…). In
  that case the low profile turns on: 60% resolution and no MSAA or order-independent translucency.
  Hexagons are merged into their parents and colored by density, so the colors keep the same scale.
  Tracks are shortened and rebuilds are slower (a Clear still empties the globe at once). "Auto /
  Low / Full / CPU only" in the Layers panel overrides it.
- **Why the CesiumJS engine and not Resium:** Resium's single bundle references about 70 Cesium
  classes (KML, CZML, 3D Tiles, glTF, Google imagery) at load time, so it pulls in nearly all of
  Cesium (4.7 MB minified here). A 60-line React context over `@cesium/engine` does the same job at
  4.0 MB, which is about the floor for CesiumJS itself.

**Hosting needs no GPU at all;** the server only serves files. The *browser* needs WebGL:

| Client without a GPU | What happens |
|---|---|
| Chrome / Edge on Windows | Software WebGL (WARP) is used automatically |
| Chrome / Edge on Linux | Start with `--enable-unsafe-swiftshader`, or set the `EnableUnsafeSwiftShader` policy |
| Firefox | Uses Mesa llvmpipe when no GPU is present |
| No WebGL at all | The globe offers the **CPU only** renderer (a 2D canvas, no WebGL); the 2D map works everywhere |

### Zones

Zones are data. The scenario player publishes them to `avian.zones.raw`; the aggregator keeps the
latest of each in the compacted `avian.zones.agg`, and a Clear deletes them all. There are three
kinds, all fictional: `flyway` (corridors 220 km either side of a flyway), `sanctuary` (polygons)
and `hpai` (avian-flu control zones: a center plus `radiusKm`). Each is draped on the ground. The
Layers panel shows live sightings inside each one, by hexagon center. `GET /api/zones` returns the
live set as GeoJSON. To publish your own, send a `ZONE` event to `avian.zones.raw` (schema:
`raw-event.schema.json`).

### Schema Registry and the web console

The ingest service registers a JSON Schema for every topic (`<topic>-value`, BACKWARD compatibility)
in **Confluent Schema Registry**, so a change that would break readers is refused. Messages stay plain
JSON on the wire, so every consumer, Kafka's CLI and the console read them as they are. A unit test
checks that every kind of record the services write validates against its schema.

**Kafbat UI** (port 8088, read-only) shows topics, messages, consumer lag and the registered
schemas. Confluent Control Center isn't used: on more than one broker it needs a paid license.
Confluent doesn't offer free support; Schema Registry is free under the Confluent Community License.
Both services can be turned off: `avian_schema_registry_enabled=false`,
`avian_kafka_ui_enabled=false`.

### The map

Colors follow a **weather-radar scale**: cyan and blue for light activity, greens, then yellow,
orange and red for heavy, magenta for extreme. The thresholds are fixed counts per hexagon, like
dBZ on a radar (sightings: 1, 2, 3, 5, 8, 13, 21, 34, 55+). The same color always means the same
amount, and a hexagon only changes color when its own count crosses a step. Hexagons are kept in a
fixed order and only re-rendered when their color changes, so the map doesn't flash while data
streams in.

### The map, offline

The US map is the public-domain Census outline from the `us-atlas` npm package, compiled into the
UI bundle. There are no tile servers and no runtime downloads. The hexagon outlines are computed in
the browser with `h3-js`.

---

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
| `GET /api/stats` | Totals, reset progress, which replica answered, `pipeline` (`processedPerSecond`, `backlog`) and `stream` (`clients`, `connects`, `drops`, `lastDropReason`) |
| `POST /api/reset` | Clear for everyone (no auth in this prototype, by design). Optional body `{"retainSpecies": ["Mallard"]}` keeps those species |
| `GET /api/zones` | The live zones as GeoJSON (empty after a Clear until something publishes more) |
| `GET /api/resources` | CPU and memory: app totals, machine totals (each machine once) and every instance's last sample |
| `GET /api/history/timeline?from=&to=&points=&fit=true` | Activity per step and Clear markers (epoch ms). With `fit`, `fromMs` starts just before the first activity or Clear in range (`requestedFromMs` keeps what was asked) |
| `GET /api/history/map?at=` | The map at that moment: cells, effort, `archived` flag |
| `GET /api/scenario`, `POST /api/scenario/start`, `POST /api/scenario/stop` | Scenario player (proxied to ingest). Start body: `{"mode":"KAFKA"\|"FILES","rate":5000,"durationSeconds":60}`, optional `"fixesPerSecond":24,"tags":24` (GPS, the defaults) and `"autoResetAtSeconds":30,"retainSpecies":[...],"stragglers":500`. Status includes `sentPerSecond` (5 s average), `inboxWaitingFiles`, `sentFixes` and `autoReset` |
| `GET /api/scenario/expected` | What the map must show once the run's data is processed (cells, effort, tracks), with `valid` |
| `GET /api/scenario/species` | Species the simulator produces |
| `GET /admin/healthcheck`, `/admin/metrics` | Dropwizard admin |

Ingest and aggregator replicas expose `GET /api/status` on their own port 8080 inside the overlay
network. For the aggregator it shows the owned partitions, the standby partitions,
`droppedPreReset` (old-generation records refused) and `retainedInFlight` (old-generation records of
a kept species that still counted).

---

## Proving it works

The test oracle is independent of Kafka. The generator computes the expected count for every
(hexagon, species) pair straight from the rows it writes. `app/tools/loadtest.py` (standard-library
Python, so it runs on an air-gapped node) then polls **every** view replica until each one matches
*exactly*. A count above the expected value fails immediately, because duplicates or pre-reset
leakage can never fix themselves.

| Scenario | What it does | Fails if |
|---|---|---|
| `clean` | Clear, drop 30,000 sightings + 25 bad rows | any hexagon/species count is off, or it takes over 60 s |
| `chaos` | Same, then `kill -9` an aggregator mid-stream | any count is off after failover |
| `reset-midflight` | Drop a 200,000-row file and a small file, Clear once 2,000 of them are counted (so the big file is mid-flight), then drop a fresh 30,000-row file | the final map differs from the fresh file alone, or drifts in the 3 s after matching |
| `history` | Drop A, then B, Clear, then drop C; query the history map at each moment | the map at A, A+B, just before the Clear (archived) or after it (C only) is off by even one count |
| `scenario-tool` | Run the scenario player for 10 s in each mode | sightings, birds, checklists or minutes counted differ from what the player sent |
| `autoreset` | 11 scenario runs that Clear themselves halfway, with injected before-the-Clear data: both modes, with and without kept species, an aggregator `kill -9`'d 1 s after the Clear, plus `--autoreset-repeat` runs with random timing and random kept species | any replica differs from the player's expected map (cells, effort, every tag's fixes), the history at "now" differs from the live map, or the injected data was never seen being dropped |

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

(In reset-midflight, `discarded/` is empty when the ingester had already finished the pre-reset
files before the Clear; either way none of them is counted after it.)

The 0.4.0 configuration was checked on a real **Docker 28.5.1** Swarm (static binaries from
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

The 0.3.1 meters were checked against independent numbers:

| Check | Result |
|---|---|
| Backlog vs `kafka-consumer-groups.sh --describe` (aggregators paused, 20,001 sightings sent) | 20,481 vs 20,481: identical. The extra 480 are transaction commit markers (40 transactions × 12 partitions); it drained to 0 with the count exact after resuming |
| Processed and sent readouts vs counted/sent totals over the same 40 s (5k/s) | 5,145 vs 5,078 and 4,924 vs 5,006 (within 2%), readout spread 5.6% |
| Browser network log, 25 s run, then a forced view restart | 1 `/api/stream` request before the restart; afterwards one refused attempt and one success, "reconnected 1×" shown |
| Overload at 20k/s for 30 s | Header: "7,617/s of 20,035/s sent · 38%", backlog 252k, "falling behind"; the run finished with no error |

Warm 30k runs take about 20 s. With the consumers paused, ingest alone moves 30,000 lines in
1.4 s. The extra time is CPU contention: nine JVMs and three brokers share two vCPUs.

Unit tests (`mvn verify`, also run inside the Docker build; 47 tests) cover CSV parsing and
rejection; the aggregation topology (counting, both reset rules, effort, history buckets across a
Clear, kept species, in-flight data of kept and cleared species, chained Clears, tracks); the
"what survives a Clear" rule on its own; the message schemas against real serialized records; the
simulated tags (same bird in every run, continuous paths); and the rate math.

---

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
(3 brokers, 2 aggregators, 1 view, warm), measured with the 0.3.1 meter and checked against
counted totals:

| Sending | Processed | Backlog | Verdict |
|---|---|---|---|
| 1,000/s | ~1,000/s | under 2k | keeps up |
| 3,000/s | ~3,000/s | 2k–5k (about 1 s) | keeps up |
| 5,000/s | ~5,080/s | 4k–8k (about 1–2 s) | keeps up |
| 20,000/s | ~7,600/s (38%) | grows ~12k/s | falls behind; drains after the run, counts still exact |

So plan on about **5,000 sightings/s sustained on 2 vCPUs**. The earlier 0.3.0 note here ("a bit
under 20k/s") was wrong: it came from a 10-second burst, which measures catch-up afterwards, not a
sustained rate. On **1 CPU** expect well under that, and a freshly started cluster processes slowly
for its first ~30 s (JIT warm-up), which is what the `lab.sh up` warm-up absorbs.

What limits it, and what doesn't:

- **The map's state doesn't grow with message count.** It's one entry per (hexagon, species). After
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

## Operating it

```bash
docker service ls                                       # everything should show N/N
docker service ps avian_aggregator                  # where replicas run
docker service logs -f avian_ingest
docker service scale avian_aggregator=4             # 1..12; Kafka rebalances partitions
docker service scale avian_view=3
docker exec $(docker ps -q -f name=avian_kafka-1) \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic avian.sightings.raw
```

- **A broker goes down:** with RF 3 and min ISR 2, the other two keep accepting writes. When it
  comes back it catches up. Its data is on its own node's disk, and Swarm brings it back on the same
  node because of the label.
- **An aggregator dies:** its partitions move to the survivors after about 10 s (session timeout).
  Standby replicas (`STREAMS_STANDBY_REPLICAS=1`) keep warm copies of the state, so takeover doesn't
  wait for a full restore.
- **Scaling doesn't happen automatically.** Swarm has no autoscaler, and that's by design here: the
  point is that you *can* run more replicas and the results stay identical.
- **Teardown:** `ansible-playbook teardown.yml` (add `-e wipe_data=true` to delete Kafka data and
  the inbox).
- **A node's IP address changed** (DHCP, a new VM network, a WSL restart). Re-run the playbook
  (or `lab.sh up`). Swarm listens on every address and advertises the node's current one, so the
  swarm keeps running after the change, and the playbook moves it to the new address, keeping its
  services, networks and labels. The swarm role reads the node's swarm state and acts on it:

  | State it finds | What the playbook does |
  |---|---|
  | Not in a swarm | Creates it (first manager) or joins it |
  | A manager at the current address | Nothing |
  | The only manager, advertising an old address | Moves the swarm to the new address (`--force-new-cluster`), keeping everything |
  | The only manager, stuck in `error` or `pending` | Leaves and starts a new swarm; the stack is redeployed, and Kafka's data and cluster ID are kept |
  | Locked, a worker, or a stuck manager in a multi-manager cluster | Stops and says exactly what to run |

  A swarm created by the first 0.4.0 release was bound to the node's address at the time. After an
  IP change it shows `error` and `swarm init` failed with "This node is already part of a swarm";
  re-running the playbook now repairs it. Set `swarm_auto_recover=false` to always stop instead.

---

## Developing

```bash
cd app
mvn verify                            # everything: UI (npm ci, lint, typecheck, build), Java, unit tests, house rules
tools/dev-local.sh up                 # a real 3-broker KRaft cluster from Maven jars, plus every service
                                      # UI on http://localhost:8081 and :8082
tools/dev-local.sh test               # all six acceptance scenarios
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
    scenario/                the player: generator, Kafka sender, file writer, oracle, auto-reset
    api/                     REST resources
  aggregator/              Kafka Streams counting, Clear handling, history buffers
  view-api/                the view service; serves the UI
    live/                    the shared in-memory map, its Kafka reader, SSE broadcasting
    history/                 24 h of history in DuckDB: writer, queries
    payload/                 JSON shapes sent to browsers
    api/                     REST resources
  ui/                      React + TypeScript, a Maven module (jar of static files under /ui)
    src/app/                 the page: header, banners, toolbar, species list
    src/data/                live stream, scenario and history hooks, aggregation, types
    src/map/                 the 2D map, timeline, color scale
    src/globe/               the 3D globe: one file per layer
    src/panels/              scenario, globe and Clear panels
  loadgen/                 seeded generator that also writes the expected counts
  config/                  one YAML per service; every value overridable by environment variable
  docker/                  the image's entrypoint and health check
  tools/                   loadtest.py (acceptance tests), dev-local.sh (no-Docker dev cluster)
  checkstyle.xml           the house rules for Java (ui/.oxlintrc.json for TypeScript)
infra/                     what deploys it
  ansible/                 site.yml, loadtest.yml, teardown.yml, repartition.yml; roles
  swarm/                   stack.yml
  scripts/                 lab.sh (one-machine lab), build-bundle.sh (air-gap bundle)
docs/                      screenshots
```

**House rules** (checked by `mvn verify`): at most 200 lines per Java or TypeScript file; one Java
type per file, with no nested classes, records or enums; one React component per file. Split by
responsibility rather than by line count: if a file is long, it is usually doing two jobs.

---

## Configuration reference

### With Ansible: one block

Everything an operator tunes is in one block, **CONFIGURATION**, in
`infra/ansible/roles/avian_common/defaults/main.yml`. Override any value in `group_vars/all.yml`
(site-wide) or in the inventory (per environment, as the lab profile does), then re-run
`ansible-playbook site.yml`. The deploy writes `avian.env` and `stack.extra.yml` to `/opt/avian`,
validates the merged stack, and prints **Applied configuration**: the settings plus what Swarm
actually holds for each service.

| | Variables | Notes |
|---|---|---|
| A. Memory | `<svc>_memory_limit`, `<svc>_memory_reservation` | `<svc>` is `kafka`, `ingest`, `aggregator`, `view`, `schema_registry`, `kafka_ui`. Also `kafka_heap_opts`, `rocksdb_total_mb`, `history_memory_limit` (inside the limits) |
| B. CPU | `<svc>_cpus_limit`, `<svc>_cpus_reservation` | Decimal cores, empty = not set. Swarm refuses a limit above the node's cores, and leaves a task Pending if no node can meet its reservation |
| C. Network | `avian_quota_producer_bytes_per_sec`, `avian_quota_consumer_bytes_per_sec` | Kafka default client quotas, per client per broker; 0 = unlimited. Swarm can't cap a service's bandwidth |
| D. I/O | `kafka_log_cleaner_io_bytes_per_sec`, `kafka_num_io_threads`, `kafka_num_network_threads`, `kafka_num_replica_fetchers`, `kafka_replication_throttle_bytes_per_sec` | Kafka's own knobs. Swarm can't cap block I/O (`docker stack deploy` ignores blkio settings). The replication throttle limits replica catch-up only where Kafka applies it (partition reassignment) |
| E. Partitions | `avian_partitions`, `avian_replication_factor`, `avian_min_insync_replicas`, `avian_raw_retention_hours` | The partition count is fixed at topic creation. A changed count stops the services with a message; `ansible-playbook repartition.yml -e confirm_wipe=yes` starts over (deletes Kafka data) |
| F. Any broker setting | `kafka_broker_extra_config: {"log.segment.bytes": 268435456}` | Passed to every broker (`foo.bar` → `KAFKA_FOO_BAR`) |
| G. Optional services | `avian_schema_registry_enabled`, `avian_kafka_ui_enabled`, `avian_kafka_ui_port`, `*_image` | Both on by default |

### Service variables

All services read `${VAR:-default}` from their YAML, so the image never needs rebuilding.

| Variable | Default | Used by |
|---|---|---|
| `KAFKA_BOOTSTRAP` | `localhost:9092` | all |
| `KAFKA_PARTITIONS` / `KAFKA_REPLICATION_FACTOR` / `KAFKA_MIN_ISR` | 12 / 3 / 2 | all (topic creation; a mismatch with existing topics stops the service) |
| `KAFKA_RAW_RETENTION_HOURS` | 168 | all (raw topics' `retention.ms` at creation) |
| `KAFKA_QUOTA_PRODUCER_BYTES_PER_SEC` / `KAFKA_QUOTA_CONSUMER_BYTES_PER_SEC` | 0 / 0 | all (default client quotas; 0 removes them) |
| `SCHEMA_REGISTRY_URL` | empty | ingest: registers the topic schemas when set |
| `NODE_NAME` | hostname | all apps: which machine a CPU/memory sample is from; Swarm sets it from the node |
| `INSTANCE_ID` | 1 | ingest, view: part of the `transactional.id`; Swarm sets it from the task slot |
| `INBOX_ROOT` | `/data/inbox` | ingest |
| `H3_RESOLUTION` | 4 | ingest, loadgen |
| `INGEST_CHUNK_SIZE` | 5000 | ingest: lines per transaction |
| `INGEST_MIN_FILE_AGE_MS` | 1000 | ingest: a file must be unchanged this long before it's claimed |
| `STREAMS_STANDBY_REPLICAS` | 1 | aggregator |
| `ROCKSDB_TOTAL_MB` | 96 | aggregator: one shared RocksDB cache + memtable budget per process (native memory) |
| `HISTORY_RETENTION_HOURS` | 24 | view: how far back the scrubber goes |
| `HISTORY_MEMORY_LIMIT` | 256MB | view: DuckDB memory cap (native, outside the Java heap) |
| `INGEST_URL` | `http://ingest:8080` | view: where scenario requests are forwarded |
| `STREAMS_COMMIT_INTERVAL_MS` | 500 | aggregator: exactly-once commit cadence. Each commit is a transaction across every partition the task touched; 500 ms cut the cold 30k run from 57 s to 41 s on the test VM |
| `BROADCAST_INTERVAL_MS` | 500 | view: how often browsers get diffs |
| `JAVA_OPTS` | `-XX:MaxRAMPercentage=70 -XX:+ExitOnOutOfMemoryError` | all |

Stack-level variables (`AVIAN_IMAGE`, `KAFKA_IMAGE`, `KAFKA_CLUSTER_ID`, `KAFKA_HEAP_OPTS`,
`AVIAN_DATA_ROOT`, `AVIAN_HTTP_PORT`, `AGGREGATOR_REPLICAS`, `VIEW_REPLICAS`, and
`KAFKA_`/`AGGREGATOR_`/`VIEW_`/`INGEST_MEMORY_LIMIT`) are rendered by Ansible into
`/opt/avian/avian.env`; CPU limits and reservations, memory reservations, extra broker
settings and the optional services go into `/opt/avian/stack.extra.yml`.

---

## Limits and next steps

- **No auth and no TLS**, as agreed for the prototype. Next steps would be SASL/SCRAM or mTLS on
  Kafka, and an auth proxy in front of `POST /api/reset`, the scenario player and the web console
  (which is read-only for that reason).
- **History size:** each view keeps up to 24 h of 10 s buckets on local disk (`/tmp`, rebuilt at
  start). A day of continuous high-rate scenarios across every hexagon is the worst case, at
  roughly hexagons × species × 8,640 buckets. If that ever matters, coarsen older buckets (10 s for
  the last hour, 1 min after that).
- **One ingest replica.** Claiming is already safe for several replicas (atomic rename plus
  per-instance transactional ids), but they would need the inbox on a shared filesystem.
- **JSON on the wire, contract in the registry.** Schemas are registered and checked in tests, but
  producers don't use Confluent's serializers, so the registry doesn't reject a bad message at send
  time. Switching to `KafkaJsonSchemaSerializer` would, at the cost of changing the wire format for
  every reader at once.
- **Not run here: the real images on Swarm, Schema Registry and Kafbat UI.** Docker 28.5.1 itself
  ran (Swarm, Ansible deploy, every setting read back), but this build environment can't download
  Docker Hub image layers (their CDN, `production.cloudfront.docker.com`, isn't on its allowlist) or
  Confluent's artifacts. So the services there were placeholders. The app itself was verified on
  the multi-process cluster above.
- **The globe weighs 1.07 MB gzipped** (CesiumJS's core: scene, globe tiles, entities). It
  downloads only when someone opens 3D, then it's cached. On Linux without a GPU, Chrome needs
  `--enable-unsafe-swiftshader` (or the `EnableUnsafeSwiftShader` policy) for any WebGL at all.
- **Zones are fictional** and simplified, for the demo.
- **RKE2 and login** are deferred. The design carries over unchanged: brokers as a StatefulSet (or
  Strimzi), `INSTANCE_ID` from the pod ordinal, views as a Deployment.
- **Kafka 4.4.0** was released on 2026-10-06. This uses the mature 4.3 line (4.3.2); moving up is a
  one-line change in `pom.xml` and the defaults.

## Glossary

The code comments use these words in these senses.

- **Report**: one message coming in: a sighting, a birding checklist (effort), a GPS fix from a
  tagged bird, a planned route, or a zone.
- **Topic**: a named stream of messages in Kafka, like `avian.sightings.raw`. Raw topics hold
  reports as they arrive; aggregate (`.agg`) topics hold the current totals.
- **Lane (partition)**: Kafka splits each topic into 12 lanes so several copies of a service can
  work side by side. Every report with the same key (the same hexagon, bird or zone) always goes
  down the same lane, so it is always handled by the same worker, in order.
- **Cell / hexagon**: one tile of the map grid (H3). A sighting is counted in the hexagon that
  contains it.
- **Clear (reset)**: wiping the shared map. A Clear marker is written into every lane of every
  raw topic; each lane wipes its totals when the marker reaches it.
- **Round (generation)**: the period between two Clears. Every report is stamped with the round it
  was sent in, so a report from before a Clear can be recognised and thrown away even if it
  arrives late.
- **Kept species (retained)**: species a Clear was told to keep; their totals carry into the new
  round instead of being wiped.
- **Tombstone**: an empty message for a key. It tells everything reading the topic that the key is
  gone, and lets Kafka delete the key's old messages.
- **Exactly once**: every report changes the totals exactly once, even if a service crashes and
  re-reads its input. Kafka does this with transactions: the reading, the counting and the writing
  are committed together or not at all.
- **Aggregator**: the service that does the counting. **View**: the service that serves the web
  page and pushes changes to every open browser. **Ingest**: the service that reads the inbox
  folder and runs the scenario player.
- **Snapshot / diff**: what the view sends a browser: the whole current state when it connects
  (snapshot), then only what changed, a few times a second (diffs).
- **Oracle / expected counts**: the scenario player's own record of exactly what it sent, used by
  the tests to check the totals on screen.
- **Ledger**: the ingest service's record of which inbox files it has already read, written in the
  same transaction as their reports, so a file is never read twice.
