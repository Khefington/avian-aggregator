# Infrastructure: lab and production

How to install, run and configure the app on Docker Swarm, from a fresh machine. Commands run from
the repository root. The pieces deployed here are described in
[docs/architecture.md](../docs/architecture.md).

- `ansible/`: the playbooks and roles (Docker, Swarm, the stack, configuration)
- `swarm/stack.yml`: the services as Swarm runs them
- `scripts/lab.sh`: one-command lab install; `scripts/build-bundle.sh`: the offline bundle

## Start here

Pick the row that matches what you have. Both paths begin with nothing installed.

| You have | Path | Time |
|---|---|---|
| One fresh machine **with internet**: a WSL (Ubuntu) install or a Rocky/RHEL 8–9 VM | [A. Lab](#a-lab-one-fresh-machine-with-internet) | about 20 min, mostly the first image build |
| **Air-gapped** RHEL 8.10–9.x production nodes | [B. Production](#b-production-air-gapped-rhel-810--9x-3-nodes). Do A first: the lab machine builds the offline bundle | about 30 min |
| You want to change the code | [app/README.md](../app/README.md#developing) | |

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
| 4/6 images | builds `avian-aggregator/app:0.5.0` (one Maven build: UI, unit tests, house rules) and pulls `apache/kafka:4.3.2`. Always runs, so changed code is picked up; unchanged code reuses Docker's cache. `NO_BUILD=1` skips it if the image exists |
| 5/6 deploy | Ansible creates a one-node Swarm, labels, folders and the stack, then waits until the app answers. The image's ID is passed to every service (`AVIAN_IMAGE_ID`), so a rebuilt image under the same tag replaces the running containers |
| warm-up | 15 s of simulated data, wait for it to drain, Clear, wait for the Clear |
| 6/6 ready | prints the URL |

#### Step 4. Look at it and prove it

- Open **http://localhost:8080**. From Windows that works for WSL; for the VM use
  `http://<vm-ip>:8080`. "3D globe" switches to the globe; **http://localhost:8088** is the Kafka
  web console (topics, records, consumer lag, schemas).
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
container limits including Schema Registry and the web console, 2 aggregators, 1 view). Pinned to a **single CPU**, the 30k
test took 24–43 s once warm (30 s on the latest run). With no warm-up, the first run after a cold
start took 99 s, almost all of it JIT compilation across seven JVMs (the three brokers alone use
~55% of the core). So `lab.sh up` ends with a 15-second warm-up scenario at 1,000/s. It waits for
that backlog to drain, then Clears, and waits for the Clear to finish (about 90 s in total on one
core). After that, the first timed run took 65 s and the next one 30 s. **One CPU does not meet the
one-minute target on the first run, even after the warm-up; two CPUs do.** Use `WARMUP=0` to skip
the warm-up. With 2 CPUs the cold run takes 34–40 s and warm runs about 20 s.

#### Step 5. Experiment with CPU and memory

Each service's CPU and memory limits and reservations, and the replica counts, can be changed and
applied with one command. Swarm restarts only the services whose settings changed:

```bash
cp infra/ansible/lab-settings.example.yml infra/ansible/lab-settings.yml   # once; then edit it
bash infra/scripts/lab.sh apply
```

`lab-settings.yml` is yours: `lab.sh` never rewrites it, and its values win over the lab profile.
Run a scenario after each change and compare **Avg sent** and **Avg processed** in the scenario
panel. Things to know:

- A **limit** caps a container; a **reservation** keeps CPU or memory free for it. Swarm leaves a
  task Pending if the machine can't meet its reservations, so on one machine keep their total
  below its cores and memory.
- A CPU limit above the machine's cores is rejected; the old container keeps running (`sudo docker
  service ps avian_aggregator` shows why).
- Java sizes its heap from the memory limit, so nothing else needs changing.
- Changing a `kafka_*` value restarts all three brokers together: Kafka is unavailable for a few
  seconds and the apps reconnect.

#### If something goes wrong

| Symptom | Fix |
|---|---|
| `Can't reach https://download.docker.com` | Behind a proxy: `export HTTPS_PROXY=http://proxy:port` (and `HTTP_PROXY`), then re-run. |
| `Couldn't install python3.12 or python3.11` | The VM has no AppStream repo enabled: `sudo dnf config-manager --set-enabled appstream` |
| Step 3 fails on Ubuntu with a held/conflicting `docker.io` | Remove the distro packages: `sudo apt-get remove docker.io containerd runc`, then re-run |
| Ready never comes (step 5 times out) | `sudo docker service ls` shows which service isn't `N/N`; `sudo docker service logs avian_<name>` shows why |
| Port 8080 already in use | Add `avian_http_port=8090` under `[swarm:vars]` in `infra/ansible/inventory.lab-local.ini`, then re-run `up` |
| Header says "reconnected N×", or the browser shows many `stream` requests | `curl -s localhost:8080/api/stats` → `stream.lastDropReason` says why. `sudo docker service ps avian_view avian_ingest` shows whether Swarm restarted a service (e.g. a failed health check under heavy load) |
| Backlog keeps growing ("falling behind") | The scenario rate is above what this machine sustains; lower it. See [How much data can it take?](../app/tools/README.md#how-much-data-can-it-take) |
| "Aggregators catching up" stays up a while | The map is already cleared; this only counts partitions still applying their clear marker, behind any backlog. Records the clear will erase are read and skipped rather than counted (about 10,000 records/s on 2 vCPUs), and anything older they send is ignored by the views. Right after an aggregator restarts, its partitions first restore their state stores (seconds). `curl -s localhost:8080/api/stats` shows `reset.partitionsReset` of `partitionCount`; each aggregator's `/api/status` shows `skippedAheadOfClear` |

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

  If a node's IP address changes after the swarm was created, the swarm shows `error` and
  `swarm init` reports "This node is already part of a swarm"; re-running the playbook repairs it.
  Set `swarm_auto_recover=false` to always stop instead.

---

## Schema Registry and the web console


The ingest service registers a JSON Schema for every topic (`<topic>-value`, BACKWARD compatibility)
in **Confluent Schema Registry**, so a change that would break readers is refused. Records stay plain
JSON on the wire, so every consumer, Kafka's CLI and the console read them as they are. A unit test
checks that every kind of record the services write validates against its schema.

**Kafbat UI** (port 8088, read-only) shows topics, records, consumer lag and the registered
schemas. Confluent Control Center isn't used: on more than one broker it needs a paid license.
Confluent doesn't offer free support; Schema Registry is free under the Confluent Community License.
Both services can be turned off: `avian_schema_registry_enabled=false`,
`avian_kafka_ui_enabled=false`.

## Configuration reference

### With Ansible: one block

Everything an operator tunes is in one block, **CONFIGURATION**, in
`infra/ansible/roles/avian_common/defaults/main.yml`. Override any value in `group_vars/all.yml`
(site-wide) or in the inventory (per environment, as the lab profile does), then re-run
`ansible-playbook site.yml`. In the lab, use `infra/ansible/lab-settings.yml` and `lab.sh apply`
([Step 5](#step-5-experiment-with-cpu-and-memory)). The deploy writes `avian.env` and `stack.extra.yml` to `/opt/avian`,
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

