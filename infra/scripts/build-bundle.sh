#!/usr/bin/env bash
# Builds everything an air-gapped cluster needs, on a machine WITH internet and Docker:
#
#   infra/scripts/build-bundle.sh                 # linux/amd64
#   PLATFORM=linux/arm64 infra/scripts/build-bundle.sh
#   WITH_ANSIBLE=1 infra/scripts/build-bundle.sh      # + ansible-core 2.16 wheels for an offline control node (Python 3.12)
#   WITH_DOCKER_RPMS=1 infra/scripts/build-bundle.sh  # + Docker CE rpms for EL8 and EL9 nodes
#   MAVEN_SETTINGS=~/.m2/settings.xml EXTRA_CA=proxy-ca.pem infra/scripts/build-bundle.sh   # behind a proxy
#
# Output: dist/avian-aggregator-bundle-<version>.tar.gz (+ .sha256). Copy it across, untar, follow README.
set -euo pipefail

cd "$(dirname "$0")/../.."   # the repository root
VERSION="${VERSION:-0.5.0}"
KAFKA_IMAGE="${KAFKA_IMAGE:-apache/kafka:4.3.2}"
APP_IMAGE="${APP_IMAGE:-avian-aggregator/app:${VERSION}}"
# Optional services (Schema Registry, Kafbat UI). Keep in step with roles/avian_common/defaults.
SCHEMA_REGISTRY_IMAGE="${SCHEMA_REGISTRY_IMAGE:-confluentinc/cp-schema-registry:8.4.1}"
KAFKA_UI_IMAGE="${KAFKA_UI_IMAGE:-kafbat/kafka-ui:v1.5.0}"
PLATFORM="${PLATFORM:-linux/amd64}"
DOCKER_VERSION="${DOCKER_VERSION:-28.5.1}"   # Docker CE rpms for the nodes (WITH_DOCKER_RPMS=1)
DOCKER="${DOCKER:-docker}"          # e.g. DOCKER="sudo docker" when not in the docker group
OUT="dist/avian-aggregator-bundle-${VERSION}"

echo "==> Building ${APP_IMAGE} for ${PLATFORM} (runs unit tests)"
secrets=()
[[ -n "${MAVEN_SETTINGS:-}" ]] && secrets+=(--secret "id=maven_settings,src=${MAVEN_SETTINGS}")
[[ -n "${EXTRA_CA:-}" ]] && secrets+=(--secret "id=extra_ca,src=${EXTRA_CA}")
DOCKER_BUILDKIT=1 $DOCKER build --platform "${PLATFORM}" "${secrets[@]}" -t "${APP_IMAGE}" app

for img in "${KAFKA_IMAGE}" "${SCHEMA_REGISTRY_IMAGE}" "${KAFKA_UI_IMAGE}"; do
  echo "==> Pulling ${img}"
  $DOCKER pull --platform "${PLATFORM}" "${img}"
done

echo "==> Assembling ${OUT}"
mkdir -p "${OUT}/images"
$DOCKER save "${APP_IMAGE}" | gzip -1 > "${OUT}/images/avian-aggregator-app-${VERSION}.tar.gz"
for img in "${KAFKA_IMAGE}" "${SCHEMA_REGISTRY_IMAGE}" "${KAFKA_UI_IMAGE}"; do
  $DOCKER save "${img}" | gzip -1 > "${OUT}/images/$(echo "${img}" | tr '/:' '__').tar.gz"
done
# The bundle is laid out the way the playbooks look for things: ansible/ next to swarm/, tools/,
# images/ and offline/.
cp -R infra/ansible infra/swarm README.md "${OUT}/"
mkdir -p "${OUT}/tools" && cp app/tools/loadtest.py "${OUT}/tools/"
rm -f "${OUT}/ansible/inventory.ini" "${OUT}/ansible/inventory.lab-local.ini"
mkdir -p "${OUT}/docs" && cp -R docs/. "${OUT}/docs/" 2>/dev/null || true
mkdir -p "${OUT}/offline/docker-packages"

if [[ "${WITH_ANSIBLE:-0}" == "1" ]]; then
  # 2.16 is the last ansible-core that manages RHEL 8 (system Python 3.6, dnf bindings), and the
  # version RHEL 8.10/9 ship. Wheels target the control node (Python 3.12, x86_64 Linux), not this one.
  echo "==> Vendoring ansible-core 2.16 wheels (for python3.12 on the control node)"
  ${PIP:-python3 -m pip} download -q --dest "${OUT}/offline/ansible-wheels" "ansible-core>=2.16,<2.17" \
    --python-version 3.12 --platform manylinux2014_x86_64 --platform manylinux_2_28_x86_64 \
    --only-binary=:all:
fi

if [[ "${WITH_DOCKER_RPMS:-0}" == "1" ]]; then
  # Only Docker's own packages. Their OS dependencies (container-selinux, iptables, ...) come from
  # the nodes' normal RHEL repos (Satellite / mirror), so nothing here can drag in a mismatched glibc.
  for el in 8 9; do
    echo "==> Docker CE ${DOCKER_VERSION} rpms for EL${el}"
    mkdir -p "${OUT}/offline/docker-packages/el${el}"
    # shellcheck disable=SC2016  # $EL and $V expand inside the container, not here
    $DOCKER run --rm -e EL="${el}" -e V="${DOCKER_VERSION}" -v "$PWD/${OUT}/offline/docker-packages/el${el}:/out" \
      "rockylinux/rockylinux:${el}" bash -ec '
        dnf install -y -q dnf-plugins-core >/dev/null
        dnf config-manager --add-repo https://download.docker.com/linux/rhel/docker-ce.repo
        sed -i "s/\$releasever/$EL/g" /etc/yum.repos.d/docker-ce.repo
        dnf download -q --destdir /out "docker-ce-3:$V-1.el$EL" "docker-ce-cli-1:$V-1.el$EL" \
          containerd.io docker-buildx-plugin'
  done
fi

(cd dist && tar czf "avian-aggregator-bundle-${VERSION}.tar.gz" "avian-aggregator-bundle-${VERSION}" \
  && sha256sum "avian-aggregator-bundle-${VERSION}.tar.gz" > "avian-aggregator-bundle-${VERSION}.tar.gz.sha256")
echo "==> dist/avian-aggregator-bundle-${VERSION}.tar.gz"
cat "dist/avian-aggregator-bundle-${VERSION}.tar.gz.sha256"
