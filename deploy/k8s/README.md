# alertengine on Kubernetes

Kustomize only (`kubectl apply -k`), no Helm.

```
deploy/k8s/
  base/            the app: namespace, config, migrate Job, api, engine, ws-ingest, daily
  deps/            in-cluster Postgres 17 and single-node Redpanda (StatefulSets with PVCs)
  overlays/kind/   base + deps, image alertengine:kind, api on NodePort 30080
  kind-cluster.yaml  kind cluster "alertengine": host 127.0.0.1:8088 -> NodePort 30080
  kind-up.sh       the whole local bring-up, safe to re-run
```

What the manifests guarantee:

- `migrate` is one Job (`parallelism: 1`), so two migrations never run at once.
  Every app pod has an initContainer that waits for that Job to complete, so
  nothing consumes or serves before the schema and the topic exist. The wait
  runs once per pod, not on a container restart after a crash.
- `ws-ingest` and `daily` are `replicas: 1` with `strategy: Recreate`: the
  old pod is gone before the new one starts.
- `engine` is a StatefulSet of shards: pod `engine-<i>` owns the partitions
  whose number leaves `i` when divided by `ENGINE_SHARDS`. Its `replicas`
  must equal `ENGINE_SHARDS` in the ConfigMap. To change the number of
  engines, scale the StatefulSet to 0, change both, and scale up.
- `api` has 2 replicas, readiness on `/readyz`, liveness on `/healthz`.
- `EVAL_TOKEN` and `TWELVEDATA_API_KEY` come from the Secret
  `alertengine-secrets`, referenced by name only. It is created from `.env`
  and is never written to the repository.

## Local: kind

Needs Docker, `kind` (`brew install kind`), `kubectl`, and `.env` in the repo root.

```sh
deploy/k8s/kind-up.sh
curl http://localhost:8088/readyz
```

The script creates the cluster if missing, builds `alertengine:kind` from a
clean export of git `HEAD` (uncommitted changes are not included), loads it
into kind, creates the Secret, applies `overlays/kind` and waits until
everything is Ready. Run it again after a commit to roll the new build out
(it re-runs the migration first).

It never touches another cluster: every command uses
`--context kind-alertengine`, and your default context is restored after
`kind create cluster`. Do the same by hand:

```sh
kubectl --context kind-alertengine -n alertengine get pods
kubectl --context kind-alertengine -n alertengine logs engine-0 -f
kind delete cluster --name alertengine      # removes everything, data included
```

Host ports 8080, 55432 and 19092 are left to the Docker Compose stack. Note
that both stacks open a Twelve Data WebSocket with the same key.

## The kill -9 check

The image is distroless, so there is no shell in the pods; kill from the node.

```sh
cd evals
python3 run_evals.py --url http://localhost:8088 --only stream --save-state /tmp/state.json

kubectl --context kind-alertengine -n alertengine get pods
docker exec alertengine-control-plane sh -c 'kill -9 $(pidof alertengine)'   # api x2, engine, ws-ingest, daily
kubectl --context kind-alertengine -n alertengine get pods -w                # RESTARTS goes up, nothing to do by hand

python3 run_evals.py --url http://localhost:8088 --after-restart /tmp/state.json
```

Only the engine: `docker exec alertengine-control-plane pkill -9 -f 'alertengine engine'`.

Dependencies (data is on PVCs and survives):

```sh
kubectl --context kind-alertengine -n alertengine delete pod postgres-0 --force --grace-period=0
kubectl --context kind-alertengine -n alertengine delete pod redpanda-0 --force --grace-period=0
```

### Restart delay on repeated kills

The kubelet restarts a crashed container immediately the first time and then
backs off: 10 s, 20 s, 40 s, 80 s, 160 s, up to 5 min. The counter resets only
after the container has run for 10 minutes. Measured on kind with defaults,
killing the engine again 5 s after each recovery: 25 s, 48 s, 85 s, 163 s.

No field in a pod spec changes this. It is the kubelet setting
`crashLoopBackOff.maxContainerRestartPeriod`, which `kind-cluster.yaml` sets
to 2 s: with it every kill recovers in about 3 s. On a cluster where the
kubelet cannot be configured, `kubectl delete pod --force --grace-period=0`
instead of killing the process gives a new pod with no backoff.

## Moving to a managed cluster

Add `overlays/<name>/kustomization.yaml` next to `overlays/kind`. It has to change:

1. **Image**: push to a registry the cluster can pull from and set it.
   The cluster nodes are most likely linux/amd64, so build for that:
   ```sh
   docker buildx build --platform linux/amd64 -t REGISTRY/alertengine:TAG --push .
   ```
   ```yaml
   images:
     - name: alertengine
       newName: REGISTRY/alertengine
       newTag: TAG
   ```
   For a private registry add an `imagePullSecrets` patch. Use a new tag per
   build; then no manual rollout restart is needed.
2. **Storage class**: `deps/` leaves `storageClassName` unset, so PVCs use the
   cluster's default class. If there is none, or another one is wanted, patch
   `volumeClaimTemplates` of `postgres` and `redpanda`. Or drop `../../deps`
   and point `DATABASE_URL` / `KAFKA_BROKERS` at managed services (take
   `DATABASE_URL` from a Secret then; the one in `base/config.yaml` carries
   the development password).
3. **Exposure**: `base` has a ClusterIP Service `api` on port 80. Add an
   Ingress to it, or patch it to `type: LoadBalancer`. Do not copy the
   NodePort patch from the kind overlay.
4. **Secret**: same command, other context:
   ```sh
   grep -E '^(EVAL_TOKEN|TWELVEDATA_API_KEY)=' .env > /tmp/s.env
   kubectl --context CTX -n alertengine create secret generic alertengine-secrets \
     --from-env-file=/tmp/s.env --dry-run=client -o yaml | kubectl --context CTX apply -f -
   rm /tmp/s.env
   ```
5. **Rollout of a new version**: a Job is immutable, so
   ```sh
   kubectl --context CTX -n alertengine delete job migrate --ignore-not-found
   kubectl --context CTX apply -k deploy/k8s/overlays/<name>
   ```
6. **Restart backoff**: see above; set the kubelet option on the node pool if
   the provider allows it.

Also worth changing there: Redpanda runs with `--mode=dev-container` (as in
docker-compose.yml), which relaxes fsync; fine for a demo, not for real data.
Stop the Compose stack's `ws-ingest` if the Twelve Data plan allows one
connection.
