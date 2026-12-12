#!/usr/bin/env bash
# Brings alertengine up on a local kind cluster with the Helm chart. Safe to
# run again: it creates what is missing, rebuilds the image from git HEAD
# and upgrades the release.
#
# Every kubectl and helm call names the context kind-alertengine explicitly,
# and the default context of your kubeconfig is put back if kind switches it.
#
#   SKIP_BUILD=1   reuse the alertengine:kind image already in the cluster
#   ENV_FILE=path  where TWELVEDATA_API_KEY and EVAL_TOKEN are read from
set -euo pipefail

CLUSTER=alertengine
CTX="kind-${CLUSTER}"
NS=alertengine
IMAGE=alertengine:kind
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "${HERE}/../.." && pwd)"
CHART="${REPO}/deploy/helm/alertengine"
ENV_FILE="${ENV_FILE:-${REPO}/.env}"
URL=http://localhost:8088

k() { kubectl --context "${CTX}" "$@"; }
say() { printf '\n==> %s\n' "$*"; }

for tool in kind kubectl helm docker git; do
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
  with_context_restored kind create cluster --config "${HERE}/cluster.yaml"
elif ! kubectl config get-contexts -o name | grep -qx "${CTX}"; then
  with_context_restored kind export kubeconfig --name "${CLUSTER}"
fi
k wait --for=condition=Ready node --all --timeout=120s >/dev/null

# --- image -----------------------------------------------------------------
# Built from a clean export of HEAD, so uncommitted work in the tree neither
# breaks the build nor leaks into the image. The tag never changes, so the
# commit is handed to the chart as the image revision: a new commit restarts
# the pods, the same one does not.
REVISION="$(git -C "${REPO}" rev-parse HEAD)"
if [[ "${SKIP_BUILD:-0}" != 1 ]]; then
  say "building ${IMAGE} from git HEAD (${REVISION:0:7})"
  mkdir "${WORK}/src"
  git -C "${REPO}" archive HEAD | tar -x -C "${WORK}/src"
  docker build -q -t "${IMAGE}" "${WORK}/src" >/dev/null
  kind load docker-image "${IMAGE}" --name "${CLUSTER}"
fi

# --- secret ----------------------------------------------------------------
# Only the two keys, straight from the env file into the cluster; the values
# are never printed and never written into the repository.
say "applying namespace and secret"
k create namespace "${NS}" --dry-run=client -o yaml | k apply -f - >/dev/null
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

# --- release ---------------------------------------------------------------
say "installing the chart"
helm --kube-context "${CTX}" -n "${NS}" upgrade --install alertengine "${CHART}" \
  -f "${CHART}/values-kind.yaml" --set "image.revision=${REVISION}" >/dev/null

say "waiting for postgres and redpanda"
k -n "${NS}" rollout status statefulset/postgres statefulset/redpanda --timeout=300s
say "waiting for the app"
for d in deployment/api statefulset/engine deployment/ws-ingest deployment/daily; do
  k -n "${NS}" rollout status "${d}" --timeout=300s
done

k -n "${NS}" get pods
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
