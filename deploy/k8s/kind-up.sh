#!/usr/bin/env bash
# Brings alertengine up on a local kind cluster. Safe to run again: it creates
# what is missing, rebuilds the image from git HEAD and rolls it out.
#
# Every kubectl call names the context kind-alertengine explicitly, and the
# default context of your kubeconfig is put back if kind switches it.
#
#   SKIP_BUILD=1   reuse the alertengine:kind image already in the cluster
#   ENV_FILE=path  where EVAL_TOKEN and TWELVEDATA_API_KEY are read from
set -euo pipefail

CLUSTER=alertengine
CTX="kind-${CLUSTER}"
NS=alertengine
IMAGE=alertengine:kind
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "${HERE}/../.." && pwd)"
ENV_FILE="${ENV_FILE:-${REPO}/.env}"
URL=http://localhost:8088

k() { kubectl --context "${CTX}" "$@"; }
say() { printf '\n==> %s\n' "$*"; }

for tool in kind kubectl docker git; do
  command -v "${tool}" >/dev/null || { echo "${tool} is not installed" >&2; exit 1; }
done

WORK="$(mktemp -d "${TMPDIR:-/tmp}/alertengine-kind.XXXXXX")"
trap 'rm -rf "${WORK}"' EXIT

# --- cluster ---------------------------------------------------------------
# kind makes its own context current; put the previous one back straight away.
with_context_restored() {
  local previous
  previous="$(kubectl config current-context 2>/dev/null || true)"
  "$@"
  if [[ -n "${previous}" && "${previous}" != "${CTX}" ]]; then
    kubectl config use-context "${previous}" >/dev/null
    echo "default kubectl context left as ${previous}"
  fi
}

if ! kind get clusters 2>/dev/null | grep -qx "${CLUSTER}"; then
  say "creating kind cluster ${CLUSTER}"
  with_context_restored kind create cluster --config "${HERE}/kind-cluster.yaml"
elif ! kubectl config get-contexts -o name | grep -qx "${CTX}"; then
  with_context_restored kind export kubeconfig --name "${CLUSTER}"
fi
k wait --for=condition=Ready node --all --timeout=120s >/dev/null

# --- image -----------------------------------------------------------------
# Built from a clean export of HEAD, so uncommitted work in the tree neither
# breaks the build nor leaks into the image.
# Layer digests, not the image ID: the ID changes on every build because of
# the build attestation, the layers only when the content does.
image_layers() { docker image inspect -f '{{json .RootFS.Layers}}' "${IMAGE}" 2>/dev/null || true; }
image_changed=0
if [[ "${SKIP_BUILD:-0}" != 1 ]]; then
  say "building ${IMAGE} from git HEAD ($(git -C "${REPO}" rev-parse --short HEAD))"
  before="$(image_layers)"
  mkdir "${WORK}/src"
  git -C "${REPO}" archive HEAD | tar -x -C "${WORK}/src"
  docker build -q -t "${IMAGE}" "${WORK}/src" >/dev/null
  after="$(image_layers)"
  in_node="$(docker exec "${CLUSTER}-control-plane" crictl images -q "docker.io/library/${IMAGE}" 2>/dev/null || true)"
  if [[ "${before}" != "${after}" || -z "${in_node}" ]]; then
    image_changed=1
    kind load docker-image "${IMAGE}" --name "${CLUSTER}"
  else
    echo "image unchanged"
  fi
fi

# --- secret ----------------------------------------------------------------
# Only the two keys, straight from the env file into the cluster; the values
# are never printed and never written into the repository.
say "applying namespace and secret"
k apply -f "${HERE}/base/namespace.yaml"
if [[ -f "${ENV_FILE}" ]]; then
  ( umask 077
    grep -E '^(EVAL_TOKEN|TWELVEDATA_API_KEY)=' "${ENV_FILE}" \
      | sed -E "s/^([A-Z_]+)=([\"'])(.*)\2[[:space:]]*$/\1=\3/" > "${WORK}/secret.env" || true )
  k -n "${NS}" create secret generic alertengine-secrets \
    --from-env-file="${WORK}/secret.env" --dry-run=client -o yaml | k apply -f - >/dev/null
  rm -f "${WORK}/secret.env"
  echo "secret/alertengine-secrets applied from ${ENV_FILE}"
elif ! k -n "${NS}" get secret alertengine-secrets >/dev/null 2>&1; then
  echo "${ENV_FILE} not found and secret alertengine-secrets does not exist" >&2
  exit 1
fi

# --- manifests -------------------------------------------------------------
# A Job cannot be edited in place. With a new image the old one is removed so
# the migration runs again before the new pods start; they wait for it.
redeploy=0
if [[ "${image_changed}" == 1 ]] && k -n "${NS}" get deployment api >/dev/null 2>&1; then
  redeploy=1
  k -n "${NS}" delete job migrate --ignore-not-found --wait=true
fi
say "applying manifests"
k apply -k "${HERE}/overlays/kind"
if [[ "${redeploy}" == 1 ]]; then
  # Same tag, new content: pods have to be replaced to pick it up.
  k -n "${NS}" rollout restart deployment/api statefulset/engine deployment/ws-ingest deployment/daily >/dev/null
fi

say "waiting for postgres and redpanda"
k -n "${NS}" rollout status statefulset/postgres statefulset/redpanda --timeout=300s
say "waiting for the migration"
k -n "${NS}" wait --for=condition=complete job/migrate --timeout=300s
say "waiting for the app"
for d in deployment/api statefulset/engine deployment/ws-ingest deployment/daily; do
  k -n "${NS}" rollout status "${d}" --timeout=300s
done

k -n "${NS}" get pods -o wide
say "checking ${URL}"
for path in /healthz /readyz; do
  for attempt in $(seq 1 30); do
    code="$(curl -s -o /dev/null -w '%{http_code}' "${URL}${path}" || true)"
    [[ "${code}" == 200 ]] && break
    sleep 1
  done
  echo "${path} -> ${code}"
  [[ "${code}" == 200 ]] || exit 1
done
echo "alertengine is up at ${URL}"
