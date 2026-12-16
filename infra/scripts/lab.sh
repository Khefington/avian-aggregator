#!/usr/bin/env bash
# Avian Aggregator on ONE fresh machine, from nothing to a running, tested stack.
#
# Supported: Rocky / RHEL / Alma 8 or 9, and Ubuntu 22.04 / 24.04 (including WSL). Needs internet
# access and a user with sudo. Everything else (Docker, Ansible, the images) is installed here.
#
#   bash infra/scripts/lab.sh up        install everything, build the images, deploy, wait until ready
#   bash infra/scripts/lab.sh test      the seven acceptance tests (12-17 minutes)
#   bash infra/scripts/lab.sh apply     re-deploy with infra/ansible/lab-settings.yml (CPU, memory,
#                                       replicas); only services whose settings changed restart
#   bash infra/scripts/lab.sh status    services and the URL
#   bash infra/scripts/lab.sh down      remove the stack (keeps data); `down --wipe` deletes data too
#   bash infra/scripts/lab.sh bundle    build the offline bundle for the air-gapped production nodes
#
# Safe to re-run: every step checks what's already done.
set -euo pipefail

SELF="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/$(basename "${BASH_SOURCE[0]}")"
cd "$(dirname "$SELF")/../.."
ROOT="$PWD"   # the repository: app/ (what is built) and infra/ (how it is deployed)
VERSION="0.5.0"
APP_IMAGE="avian-aggregator/app:${VERSION}"
KAFKA_IMAGE="apache/kafka:4.3.2"
VENV="$ROOT/.venv-ansible"
INVENTORY="$ROOT/infra/ansible/inventory.lab-local.ini"
SETTINGS="$ROOT/infra/ansible/lab-settings.yml"   # yours; see lab-settings.example.yml

say()  { printf '\n\033[1m==> %s\033[0m\n' "$*"; }
note() { printf '    %s\n' "$*"; }
die()  { printf '\n\033[31mERROR:\033[0m %s\n' "$*" >&2; exit 1; }

# ---------------------------------------------------------------- environment checks

detect_os() {
  [[ -r /etc/os-release ]] || die "Can't read /etc/os-release; unsupported OS."
  # shellcheck disable=SC1091
  . /etc/os-release
  OS_ID="${ID}"; OS_LIKE="${ID_LIKE:-}"; OS_MAJOR="${VERSION_ID%%.*}"
  if [[ "$OS_ID $OS_LIKE" =~ (rhel|centos|fedora|rocky|almalinux) ]]; then
    FAMILY=rhel
    [[ "$OS_MAJOR" == 8 || "$OS_MAJOR" == 9 ]] || die "RHEL family $VERSION_ID: only 8 and 9 are supported."
  elif [[ "$OS_ID $OS_LIKE" =~ (ubuntu|debian) ]]; then
    FAMILY=debian
  else
    die "Unsupported OS '$PRETTY_NAME'. Use Rocky/RHEL 8-9 or Ubuntu."
  fi
  IS_WSL=false
  grep -qi microsoft /proc/version 2>/dev/null && IS_WSL=true
  note "OS: $PRETTY_NAME ($FAMILY)$([[ $IS_WSL == true ]] && echo ', running under WSL')"
}

check_sudo() {
  if [[ $EUID -eq 0 ]]; then SUDO=""; else
    command -v sudo >/dev/null || die "sudo is not installed. Run as root, or install sudo."
    sudo -v || die "This user needs sudo rights."
    SUDO="sudo"
  fi
}

check_wsl_systemd() {
  [[ $IS_WSL == true ]] || return 0
  if [[ "$(ps -p 1 -o comm= 2>/dev/null)" != systemd ]]; then
    say "WSL needs systemd for Docker. Turning it on."
    printf '[boot]\nsystemd=true\n' | $SUDO tee /etc/wsl.conf >/dev/null
    note "Now, in Windows PowerShell, run:   wsl --shutdown"
    note "then reopen this WSL terminal and run:   bash infra/scripts/lab.sh up"
    exit 0
  fi
}

check_resources() {
  local cpus mem_gb
  cpus=$(nproc)
  mem_gb=$(awk '/MemTotal/ {printf "%d", $2/1024/1024}' /proc/meminfo)
  note "Resources: ${cpus} CPU, ${mem_gb} GB RAM"
  (( mem_gb >= 6 )) || note "WARNING: under 6 GB RAM. The lab profile needs about 4.5 GB for containers."
  (( cpus >= 2 )) || note "NOTE: 1 CPU works, but the first 30k run after a cold start takes ~50 s."
}

check_internet() {
  [[ "${SKIP_INTERNET_CHECK:-0}" == 1 ]] && { note "Internet check skipped"; return 0; }
  local host
  for host in download.docker.com registry-1.docker.io pypi.org; do
    curl -sS -o /dev/null -m 10 "https://$host" 2>/dev/null \
      || die "Can't reach https://$host. This script needs internet (or a proxy in HTTPS_PROXY)."
  done
  note "Internet: ok"
}

# ---------------------------------------------------------------- installs

install_base_packages() {
  say "1/6 Base packages (python, git, curl)"
  if [[ $FAMILY == rhel ]]; then
    # python3.12 for Ansible's controller side; the OS python stays untouched for dnf.
    $SUDO dnf install -y -q curl tar gzip git python3.12 python3.12-pip \
      || $SUDO dnf install -y -q curl tar gzip git python3.11 python3.11-pip
    PY=$(command -v python3.12 || command -v python3.11 || true)
    [[ -n "$PY" ]] || die "Couldn't install python3.12 or python3.11 from your dnf repos (needs AppStream)."
  else
    $SUDO apt-get update -qq
    $SUDO DEBIAN_FRONTEND=noninteractive apt-get install -y -qq curl git python3 python3-venv python3-pip >/dev/null
    PY=$(command -v python3)
  fi
  note "Python for Ansible: $($PY --version)"
}

install_ansible() {
  say "2/6 Ansible (ansible-core 2.16 in $VENV)"
  # 2.16 is the last ansible-core that can manage RHEL 8 nodes (system Python 3.6).
  if [[ ! -x "$VENV/bin/ansible-playbook" ]]; then
    "$PY" -m venv "$VENV"
    "$VENV/bin/pip" install -q --upgrade pip
    "$VENV/bin/pip" install -q "ansible-core>=2.16,<2.17"
  fi
  note "$("$VENV/bin/ansible" --version | head -1)"
}

write_inventory() {
  cat > "$INVENTORY" <<'EOF'
# Written by infra/scripts/lab.sh: this machine runs everything (lab profile).
[swarm_managers]
localhost ansible_connection=local avian_kafka_ids=[1,2,3] avian_ingest=true

[swarm:children]
swarm_managers

[swarm:vars]
ansible_python_interpreter=auto_silent
kafka_heap_opts=-Xms384m -Xmx384m
kafka_memory_limit=768M
avian_aggregator_replicas=2
avian_view_replicas=1
aggregator_memory_limit=640M
view_memory_limit=896M
history_memory_limit=160MB
rocksdb_total_mb=64
ingest_memory_limit=512M
schema_registry_memory_limit=448M
kafka_ui_memory_limit=448M
# Optional services cost ~0.9 GB and some CPU at startup; turn them off on a 1-CPU box if needed:
# avian_schema_registry_enabled=false
# avian_kafka_ui_enabled=false
EOF
}

playbook() { # runs as root against this machine; no SSH, no become prompts
  local mine=()
  # your settings win over the lab profile (Ansible extra vars); a file of only comments is skipped
  if [[ -f "$SETTINGS" ]] && grep -qvE '^[[:space:]]*(#|$)' "$SETTINGS"; then
    mine=(-e "@$SETTINGS")
  fi
  (cd "$ROOT/infra/ansible" && $SUDO env ANSIBLE_CONFIG="$ROOT/infra/ansible/ansible.cfg" \
    "$VENV/bin/ansible-playbook" -i "$INVENTORY" "${mine[@]}" "$@")
}

install_docker() {
  say "3/6 Docker Engine"
  # Snap Docker is confined to $HOME: it can't read /opt/avian/stack.yml or mount /srv/avian.
  if command -v snap >/dev/null 2>&1 && snap list docker >/dev/null 2>&1; then
    die "Docker is installed as a snap, which can't see /opt or /srv (the stack file and data live there).
       Remove it, then re-run (Docker CE gets installed from Docker's apt repo instead):
         sudo snap remove --purge docker
         hash -r
         bash infra/scripts/lab.sh up"
  fi
  if docker info --format '{{.OperatingSystem}}' 2>/dev/null | grep -qi 'docker desktop'; then
    die "This shell is wired to Docker Desktop. Swarm bind mounts would land in Desktop's VM, not here.
       In Docker Desktop: Settings > Resources > WSL integration > turn it off for this distro,
       then reopen the shell and re-run: bash infra/scripts/lab.sh up"
  fi
  # RHEL's podman-docker provides a fake `docker`; that's not Docker Engine and can't run a Swarm.
  if $SUDO docker info >/dev/null 2>&1 && ! docker --version 2>/dev/null | grep -qi podman; then
    local v
    v=$($SUDO docker version --format '{{.Server.Version}}')
    note "Docker already running: $v"
    [[ "$v" == 28.* ]] || note "NOTE: this project targets Docker 28.5.1; $v is untested here."
  else
    playbook site.yml --tags docker -e docker_install_method=repo
  fi
  if [[ -n "$SUDO" ]] && ! id -nG | grep -qw docker; then
    $SUDO usermod -aG docker "$USER" || true
    note "Added $USER to the docker group (takes effect at your next login)."
  fi
}

build_images() {
  say "4/6 Images: building ${APP_IMAGE} (5-10 min on 1-2 CPU) and pulling ${KAFKA_IMAGE}"
  $SUDO docker buildx version >/dev/null 2>&1 \
    || die "Docker's buildx plugin is missing (needed for BuildKit). Install docker-buildx-plugin."
  # Always build: Docker's layer cache makes an unchanged build take seconds, and a changed one
  # must never be skipped. The deploy step passes the image ID to the services, so Swarm replaces
  # the containers whenever the image changed.
  if [[ "${NO_BUILD:-0}" == 1 ]] && $SUDO docker image inspect "$APP_IMAGE" >/dev/null 2>&1; then
    note "NO_BUILD=1: using the existing ${APP_IMAGE}"
  else
    $SUDO env DOCKER_BUILDKIT=1 docker build -t "$APP_IMAGE" "$ROOT/app"
  fi
  for img in "$KAFKA_IMAGE" confluentinc/cp-schema-registry:8.4.1 kafbat/kafka-ui:v1.5.0; do
    $SUDO docker image inspect "$img" >/dev/null 2>&1 || $SUDO docker pull "$img"
  done
}

remove_legacy_stack() {
  # Before 0.2.0 the project was called Birdwatch; its stack would hold port 8080 and the brokers.
  if $SUDO docker stack ls --format '{{.Name}}' 2>/dev/null | grep -qx birdwatch; then
    note "Removing the old 'birdwatch' stack (the project is now Avian Aggregator)."
    $SUDO docker stack rm birdwatch >/dev/null
    while [[ -n "$($SUDO docker ps -q -f label=com.docker.stack.namespace=birdwatch)" ]]; do sleep 2; done
    local label node
    node=$($SUDO docker info --format '{{.Swarm.NodeID}}')
    for label in birdwatch.kafka-1 birdwatch.kafka-2 birdwatch.kafka-3 birdwatch.ingest; do
      $SUDO docker node update --label-rm "$label" "$node" >/dev/null 2>&1 || true
    done
    note "Old data is left in /srv/birdwatch and /opt/birdwatch; delete them when you like."
  fi
}

deploy() {
  say "5/6 Swarm + stack (Ansible: swarm init, labels, folders, deploy, wait until ready)"
  remove_legacy_stack
  playbook site.yml --tags app -e docker_install_method=preinstalled
}

warm_up() {
  # On 1-2 CPUs the first run after a cold start is mostly JIT compilation in seven JVMs (99 s vs
  # 24-43 s warm on one core). A short scenario then a Clear means your first real run is warm.
  [[ "${WARMUP:-1}" == 1 ]] || return 0
  local api=http://localhost:8080/api
  say "Warm-up: 15 s of simulated data at 1,000/s, then Clear (WARMUP=0 skips this)"
  local tries=0
  until curl -sf -X POST -H 'Content-Type: application/json' \
      -d '{"mode":"KAFKA","rate":1000,"durationSeconds":15,"seed":1}' \
      "$api/scenario/start" >/dev/null; do
    tries=$((tries + 1))
    (( tries < 30 )) || { note "Warm-up skipped (scenario API not ready after 60 s)"; return 0; }
    sleep 2
  done
  while curl -sf "$api/scenario" | grep -q '"running":true'; do sleep 2; done
  # Let the backlog drain (totals unchanged for ~6 s) so the Clear is not queued behind it.
  local last="" now quiet=0 waited=0
  while (( quiet < 3 && waited < 300 )); do
    now=$(curl -sf "$api/stats" | grep -o '"totals":{[^}]*}') || now=""
    if [[ -n "$now" && "$now" == "$last" ]]; then quiet=$((quiet + 1)); else quiet=0; last=$now; fi
    sleep 2; waited=$((waited + 2))
  done
  local id
  id=$(curl -sf -X POST "$api/reset" | grep -o '"resetId":[0-9]*' | cut -d: -f2) || id=""
  waited=0
  until [[ -z "$id" ]] || (( waited >= 120 )) \
      || curl -sf "$api/stats" | grep -q "\"resetId\":$id,\"partitionsReset\":[0-9]*,\"partitionCount\":[0-9]*,\"complete\":true"; do
    sleep 2; waited=$((waited + 2))
  done
  note "Done. The warm-up shows on the history timeline before the first Clear."
}

print_url() {
  local ip
  ip=$(hostname -I 2>/dev/null | awk '{print $1}')
  say "6/6 Ready"
  note "UI:            http://localhost:8080   (from another machine: http://${ip:-<this-ip>}:8080)"
  note "Drop CSVs in:  /srv/avian/inbox/sightings/"
  note "Run the tests: bash infra/scripts/lab.sh test"
}

# ---------------------------------------------------------------- commands

cmd_up() {
  say "Avian Aggregator lab setup"
  detect_os; check_sudo; check_wsl_systemd; check_resources; check_internet
  install_base_packages
  install_ansible
  write_inventory
  install_docker
  build_images
  deploy
  warm_up
  print_url
}

cmd_test() {
  [[ -f "$INVENTORY" ]] || die "Run 'bash infra/scripts/lab.sh up' first."
  check_sudo
  say "Acceptance tests: clean, chaos, reset-midflight, history, scenario-tool, autoreset, throughput (12-17 minutes)"
  playbook loadtest.yml "$@"
}

cmd_apply() {
  [[ -f "$INVENTORY" ]] || die "Run 'bash infra/scripts/lab.sh up' first."
  [[ -f "$SETTINGS" ]] || note "No ${SETTINGS#"$ROOT"/} yet; copy lab-settings.example.yml to start."
  check_sudo
  NO_BUILD=1 build_images
  deploy
  print_url
}

cmd_status() {
  check_sudo
  $SUDO docker service ls --filter label=com.docker.stack.namespace=avian
  curl -s localhost:8080/api/stats && echo
}

cmd_down() {
  [[ -f "$INVENTORY" ]] || die "Nothing to remove (no lab inventory)."
  check_sudo
  if [[ "${1:-}" == --wipe ]]; then playbook teardown.yml -e wipe_data=true
  else playbook teardown.yml; fi
}

cmd_bundle() {
  check_sudo
  [[ -x "$VENV/bin/pip" ]] || die "Run 'bash infra/scripts/lab.sh up' first (it installs what the bundle build needs)."
  say "Offline bundle for the production nodes: images + Ansible 2.16 wheels + Docker rpms (EL8, EL9)"
  DOCKER="$SUDO docker" PIP="$VENV/bin/pip" WITH_ANSIBLE=1 WITH_DOCKER_RPMS=1 \
    bash "$ROOT/infra/scripts/build-bundle.sh"
}

main() {
  case "${1:-}" in
    up) cmd_up ;;
    test) shift; cmd_test "$@" ;;
    apply) cmd_apply ;;
    status) cmd_status ;;
    down) shift; cmd_down "${1:-}" ;;
    bundle) cmd_bundle ;;
    *) sed -n '2,15p' "$SELF"; exit 64 ;;
  esac
}

# Run only when executed, so the functions can be sourced for testing.
if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then main "$@"; fi
