# alertengine on Kubernetes

One Helm chart, one values file per environment.

```
deploy/
  helm/alertengine/
    values.yaml        defaults, every setting documented
    values-kind.yaml   local cluster: local image, API on a NodePort
    values-prod.yaml   production: image from the registry, Ingress with TLS
    templates/         api, engine, ws-ingest + daily, config, ingress, postgres, redpanda
  kind/
    cluster.yaml       kind cluster "alertengine": host 127.0.0.1:8088 -> NodePort 30080
    up.sh              the whole local bring-up, safe to re-run
```

What the chart guarantees:

- **The schema always matches the code.** Every app pod runs `alertengine
  migrate` as an init container before its main container starts, on install
  and on upgrade alike. Migrations take a lock in Postgres, so pods starting
  together apply each migration once. There is no migration Job to delete
  and no ordering between resources to arrange. While Postgres or Kafka is
  still starting, the init container fails and is started again.
- **The number of engines is one value.** `engine.shards` sets both the
  replicas of the engine StatefulSet and `ENGINE_SHARDS`. Pod `engine-<i>`
  owns the partitions whose number leaves `i` when divided by the count. To
  change it on a running cluster, scale the StatefulSet to 0 first, then
  upgrade with the new number: engines started with different counts would
  split the partitions differently.
- `ws-ingest` and `daily` are one replica each with `Recreate`: the old pod
  is gone before the new one starts.
- `api` is stateless: several replicas, readiness on `/readyz` (Postgres and
  Kafka reachable), liveness on `/healthz`.
- Pods restart when the configuration changes (a checksum annotation) and
  when the image does (a new tag, or `image.revision` with a fixed tag).
- `TWELVEDATA_API_KEY` and the optional `EVAL_TOKEN` come from the Secret
  `alertengine-secrets`, created outside the chart: no key is ever in a
  values file or in the repository.

## Local: kind

Needs Docker, `kind`, `kubectl`, `helm` (`brew install kind helm`) and `.env`
in the repository root.

```sh
deploy/kind/up.sh
curl http://localhost:8088/readyz
```

The script creates the cluster if missing, builds `alertengine:kind` from a
clean export of git `HEAD` (uncommitted changes are not included), loads it
into kind, creates the Secret from `.env` and installs or upgrades the
release. Run it again after a commit to roll the new build out.

It never touches another cluster: every command names the context
`kind-alertengine`, and your default context is restored after
`kind create cluster`. By hand:

```sh
kubectl --context kind-alertengine -n alertengine get pods
kubectl --context kind-alertengine -n alertengine logs engine-0 -f
helm --kube-context kind-alertengine -n alertengine history alertengine
kind delete cluster --name alertengine      # removes everything, data included
```

Host ports 8080, 55432 and 19092 are left to the Docker Compose stack. Both
stacks open a Twelve Data WebSocket with the same key.

## Production

CI pushes `ghcr.io/axvm/alerting:<git sha>` for every commit on `master`.
With `CTX` the cluster's kubectl context:

```sh
kubectl --context CTX create namespace alertengine

# The secret: only the two keys, from .env, never printed.
grep -E '^(EVAL_TOKEN|TWELVEDATA_API_KEY)=' .env > /tmp/s.env
kubectl --context CTX -n alertengine create secret generic alertengine-secrets \
  --from-env-file=/tmp/s.env --dry-run=client -o yaml | kubectl --context CTX apply -f -
rm /tmp/s.env

helm --kube-context CTX -n alertengine upgrade --install alertengine deploy/helm/alertengine \
  -f deploy/helm/alertengine/values-prod.yaml \
  --set image.tag="$(git rev-parse HEAD)" \
  --set ingress.host=alerts.example.com
```

The same command rolls out a new version; `helm rollback alertengine` goes
back. What `values-prod.yaml` expects from the cluster, and what to change
when it differs:

- **Ingress and TLS**: an ingress controller of class `nginx` and a
  cert-manager ClusterIssuer named `letsencrypt`. Other names go into
  `ingress.className` and `ingress.annotations`. Without an ingress
  controller, set `ingress.enabled=false` and `api.service.type=LoadBalancer`
  and terminate TLS in front of it.
- **Image pull**: while the package on ghcr.io is private, create a pull
  secret and name it in `imagePullSecrets`.
- **Storage**: Postgres and Redpanda claim volumes of the cluster's default
  storage class; `deps.*.storageClass` names another.
- **Managed services**: `deps.postgres.enabled=false` with `DATABASE_URL` in
  the Secret (it wins over the ConfigMap), `deps.redpanda.enabled=false`
  with `kafkaBrokers`.

Not production-grade as it stands: the in-cluster Postgres uses the
development password and Redpanda runs as a single node with
`--mode=dev-container`, which relaxes fsync. Fine for a demo, not for data
that matters.

## The kill -9 check

The image is distroless, so there is no shell in the pods; kill from the node.

```sh
cd evals
python3 run_evals.py --url http://localhost:8088 --only stream --save-state /tmp/state.json

docker exec alertengine-control-plane sh -c 'kill -9 $(pidof alertengine)'   # every app process
kubectl --context kind-alertengine -n alertengine get pods -w                # RESTARTS goes up, nothing to do by hand

python3 run_evals.py --url http://localhost:8088 --after-restart /tmp/state.json
```

Only the engines: `docker exec alertengine-control-plane pkill -9 -f 'alertengine engine'`.

Dependencies (data is on volumes and survives):

```sh
kubectl --context kind-alertengine -n alertengine delete pod postgres-0 --force --grace-period=0
kubectl --context kind-alertengine -n alertengine delete pod redpanda-0 --force --grace-period=0
```

### Restart delay on repeated kills

The kubelet restarts a crashed container immediately the first time and then
backs off: 10 s, 20 s, 40 s, up to 5 min. The counter resets only after the
container has run for 10 minutes. Measured on kind with defaults, killing
the engine again 5 s after each recovery: 25 s, 48 s, 85 s, 163 s.

No field in a pod spec changes this. It is the kubelet setting
`crashLoopBackOff.maxContainerRestartPeriod`, which `kind/cluster.yaml` sets
to 2 s: with it every kill recovers in about 3 s. On a managed cluster it
comes from the node pool's kubelet configuration, if the provider allows
it; otherwise `kubectl delete pod --force --grace-period=0` instead of
killing the process gives a new pod with no backoff.
