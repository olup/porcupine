# Experimental hosted worker on K3s

These manifests describe a single durable Porcupine worker running the released
`0.38.0` image on a private K3s cluster, with PostgreSQL on a separate machine
and analytical objects in S3. They are an experiment, not a supported Kubernetes
installation or a production-ready Helm chart. The basic `worker.yaml` uses
all default roles, including colocated compaction. The optional split deployment
requires a separate compaction runner. Do not apply both worker manifests. See
the [hosted runtime reference](../../docs/reference/shared-deployment.md) for storage, readiness,
recovery and sizing requirements.

## Prerequisites

- An isolated K3s cluster with the `local-path` storage class, a dedicated 2 vCPU /
  4 GiB worker node and a private network to PostgreSQL. The PostgreSQL service
  is provisioned separately; it is not part of these manifests.
- A fresh PostgreSQL database with its own login and an existing S3 bucket
  and dedicated prefix, with credentials restricted to this deployment. A
  restored database and its matching analytical objects can also be used.
- Private access to the API. The optional ingress assumes K3s's Traefik ingress
  controller and a private, non-internet-facing ingress endpoint. If the cluster
  has a public ingress, omit `ingress.yaml`; access the service on the private
  cluster network instead. For any non-isolated deployment, configure HTTPS
  and appropriate network controls before routing traffic.
- Configure credentials, PostgreSQL backups, S3 versioning and cleanup
  retention as described in the [hosted runtime reference](../../docs/reference/shared-deployment.md#recovery-and-retention).

Confirm the Kubernetes context is the isolated cluster before creating resources:

```sh
kubectl config current-context
kubectl create namespace porcupine-bench
kubectl label node <worker-node> porcupine-role=worker
```

## Configuration

Create two private configuration files outside the repository. Use mode 600 for
any file containing credentials. Do not commit these files or export a populated
Secret as YAML. Kubernetes Secrets are not encrypted at rest by default: restrict
access and enable the cluster's secret encryption for sensitive deployments.

`storage.env` contains deployment-specific settings. Substitute values for the
bucket, prefix and region; omit the endpoint and path-style lines for AWS S3.

```dotenv
PORCUPINE_DUCKLAKE_S3_BUCKET=<dedicated-bucket>
PORCUPINE_DUCKLAKE_S3_PREFIX=<dedicated-prefix>
PORCUPINE_DUCKLAKE_S3_REGION=<region>
PORCUPINE_DUCKLAKE_S3_ENDPOINT=<https-s3-endpoint>
PORCUPINE_DUCKLAKE_S3_PATH_STYLE=true
```

`secrets.env` contains the actual values of these environment variables (one
`KEY=value` line each):

- `PORCUPINE_CONTROL_DATABASE_URL`: PostgreSQL URL, with credentials and the
  appropriate TLS policy. Do not use an unencrypted connection on a public
  network. Porcupine uses the same URL for the shared control store and DuckLake.
- `PORCUPINE_BOOTSTRAP_TOKEN`: fresh bootstrap token (`openssl rand -hex 32`)
  or the existing bootstrap token when restoring an instance.
- `PORCUPINE_PIPELINE_KEY`: stable encryption key (`openssl rand -base64 32`).
  Reuse the original key when restoring encrypted pipeline credentials.
- `PORCUPINE_DUCKLAKE_S3_ACCESS_KEY_ID` and
  `PORCUPINE_DUCKLAKE_S3_SECRET_ACCESS_KEY`: the dedicated S3 credentials.

Create the ConfigMap and Secret from these private files rather than passing
secret values as command-line arguments:

```sh
kubectl -n porcupine-bench create configmap porcupine-storage --from-env-file=/private/path/storage.env
kubectl -n porcupine-bench create secret generic porcupine-secrets --from-env-file=/private/path/secrets.env
```

For recovery deployments, configure the restore window, cleanup grace, reader
time and safety margin using the applicable `PORCUPINE_DUCKLAKE_RESTORE_*` and
`PORCUPINE_DUCKLAKE_CLEANUP_GRACE` settings in `storage.env`. Add
`PORCUPINE_DUCKLAKE_RESTORE_FLOOR_FILE=/run/porcupine/restore/restore-floor`
if using the operator-maintained restore floor. Create the ConfigMap before
starting the worker:

```sh
kubectl -n porcupine-bench create configmap porcupine-restore --from-file=restore-floor=/private/path/restore-floor
```

The file holds one RFC3339 timestamp. Use a floor derived from the actual
recovery evidence, not a timestamp invented for this example. The manifest
mounts the ConfigMap read-only; it is optional unless the floor is configured.

The sample does not enable the OAuth authorization server. If restoring an
instance that uses OAuth, preserve its authentication configuration and set
`PORCUPINE_OAUTH_ISSUER` to the configured HTTPS issuer. The server rejects an
HTTP issuer except on loopback. The private HTTP benchmark uses native
credentials; it does not test remote OAuth discovery or login.

## Run with default roles

The basic manifest keeps compaction colocated with capture and queries. It does
not require KEDA or a separate runner. The v0.38.0 experiment below tested the
split deployment, not this default-role manifest.

```sh
kubectl -n porcupine-bench apply -f deployment/k8s/worker.yaml
kubectl -n porcupine-bench rollout status statefulset/porcupine-worker --timeout=300s
kubectl -n porcupine-bench get pods,pvc,services -o wide
kubectl -n porcupine-bench exec porcupine-worker-0 -- /porcupine config check
```

For a cluster whose ingress is accessible only on the private network:

```sh
kubectl -n porcupine-bench apply -f deployment/k8s/ingress.yaml
```

Resolve `porcupine.test` to the private ingress address on the client. The API
path has no rewrite, and the public health endpoints are available at
`http://porcupine.test/healthz` and `/readyz`. For direct local administration
without any ingress, use `kubectl -n porcupine-bench port-forward
service/porcupine 8080:8080` and `http://localhost:8080`. Verify readiness and
[delivery](../../docs/reference/instance-status.md#verify-delivery-before-routing-traffic)
before sending traffic. Use the original client-side event IDs when retrying
failed acceptance requests.

## Why a StatefulSet?

- `porcupine-worker-0` gets its own `journal-porcupine-worker-0` PVC. The server
  creates SQLite and its WAL in a private child directory within the mount.
  A restarted or replaced pod on the same node reopens the same journal.
- Hosted durable acknowledgment occurs after the SQLite journal commits. If the
  worker disappears before flushing, the journal must remain available for its
  successor. A local-path PV is tied to the selected node. It does **not** offer
  failover to another node or protection from permanent local disk loss.
- DuckLake scratch and the Parquet cache use `emptyDir`, separate from the journal.
  A pod replacement starts with cold scratch data. Shared PostgreSQL metadata
  and S3 objects stay outside the worker.
- The worker's 2 GiB cgroup memory limit and 2-CPU ceiling match the native
  2 vCPU bench's worker limits. The scheduler reserves fewer resources so K3s
  system daemons have room. The 10 GiB journal claim and 8 GiB scratch size are
  starting points, not hard durability or cost bounds. K3s local-path storage
  does not enforce a disk quota per claim. Monitor node free space, journal
  backlog, temporary files, CPU throttling and memory usage.
- The image runs as UID/GID 65532. The root filesystem (including the packaged
  DuckDB extensions) is read-only. The journal, scratch and `/tmp` mounts are
  writable. A storage class that provisions directories without suitable write
  permissions needs an operator-prepared volume for this UID/GID.
- Readiness uses `/readyz` so sustained loss of readiness removes the pod
  from Service routing. Require two failed probes, each with a four-second
  timeout: the initial benchmark used one two-second timeout and experienced
  a transient withdrawal of its only endpoint during capture. The v0.38.0
  split-role experiment used the revised probe. Liveness uses `/healthz`, not
  the PostgreSQL-dependent readiness endpoint. Startup allows up to three
  minutes to recover. The
  75-second termination grace includes HTTP shutdown, journal draining and
  cleanup; it is not a guarantee that every event was published.
- The metrics listener binds to the Pod's private IP from the downward API;
  the released binary rejects a wildcard metrics bind. The API ingress does
  not publish it. Use
  `service/porcupine-metrics` port 9091 from a trusted in-cluster monitoring
  system, or a locally bound `kubectl port-forward` for measurements. Restrict
  cluster access to the metrics port.

This is a **single-worker** experiment; simply increasing replicas is not a
validated capacity or failover plan. Each worker requires its own durable journal
and sufficient local resources; all workers use matching shared settings and
pipeline keys. Plan the volume lifecycle before changing replica count.

## Optional split deployment with KEDA

The [Kubernetes job runner design](../../docs/design/kubernetes-job-runner.md)
records the 6 December 2026 experiment and its limits. This configuration ran
one capture/query worker and 0–2 compaction runners, with PostgreSQL outside
the cluster. The capture and file-growth targets were not met. Keep colocated
compaction as the default unless you size and verify a separate pool.

The runner and Prometheus manifests select a second node with
`porcupine-role=generator`. In the experiment this node also ran the K3s
control plane, KEDA and benchmark driver. It had 2 vCPU and 4 GiB of RAM.
The compactor has a 1 CPU / 1 GiB limit and one concurrent unit per Pod.
Two replicas are an experiment cap, not a fleet-sizing recommendation.

Before starting the split deployment:

1. Label the second node. Install KEDA from its pinned upstream
   [v2.21.1 release manifest](https://github.com/kedacore/keda/releases/tag/v2.21.1).
   The downloaded upstream bundle in the experiment had SHA256
   `a84d4e6a53df3ad88f6a69e3288b6cbbd699746f9deaea8c7237cbc345061d58`.
   Review the upstream controller RBAC for your cluster.
2. Configure the worker's normal ConfigMap and Secret as above.
3. Create a private `runner.json` outside this repository (mode 600), using
   the [configuration reference](../../docs/reference/configuration.md#hosted-background-job-roles).
   Copy the worker's actual hosted shared database, S3, pipeline, bootstrap,
   authentication and recovery settings into the JSON configuration format.
   Set `roles` to `["jobs"]`, `jobs.kinds` to `["compact"]`,
   `jobs.concurrency` to `1`, and `metrics.enabled` to `false`.
   Omit local journal and DuckLake directory settings. When using the restore
   floor, point `ducklake.restore_floor_file` at
   `/run/porcupine/restore/restore-floor`, just as for the worker.
   Keep this file private and do not pass credential values as command arguments.

```sh
kubectl label node <runner-node> porcupine-role=generator
kubectl apply --server-side -f https://github.com/kedacore/keda/releases/download/v2.21.1/keda-2.21.1.yaml
kubectl -n keda wait --for=condition=Available deployment --all --timeout=300s
kubectl wait --for=condition=Available apiservice/v1beta1.external.metrics.k8s.io --timeout=300s
kubectl -n porcupine-bench create secret generic porcupine-runner-config --from-file=runner.json=/private/path/runner.json
```

The experiment placed the three KEDA Deployments on the generator node too,
by adding the same node selector to their upstream templates. KEDA and
Prometheus services were ClusterIP only. Neither metrics endpoint has an
Ingress.

The runner mounts the JSON Secret instead of importing credentials with
`envFrom`, which KEDA resolves even for this Prometheus trigger. The trigger
does not receive database, S3 or bootstrap credentials. The upstream KEDA
controller service account can still read Secrets. This example is for an
isolated cluster; review and restrict controller and network access before
using KEDA around untrusted workloads.

Apply the split worker **instead of** `worker.yaml`. The initial runner count
is zero and the scaler starts paused at zero so you can inspect worker
readiness and the metrics source before enabling compaction.

```sh
kubectl -n porcupine-bench apply -f deployment/k8s/worker-split.yaml
kubectl -n porcupine-bench rollout status statefulset/porcupine-worker --timeout=300s
kubectl -n porcupine-bench apply -f deployment/k8s/runner.yaml
kubectl -n porcupine-bench apply -f deployment/k8s/prometheus.yaml
kubectl -n porcupine-bench rollout status deployment/porcupine-prometheus --timeout=300s
kubectl -n porcupine-bench apply -f deployment/k8s/scaledobject.yaml
kubectl -n porcupine-bench get pods,pvc,scaledobject
```

Prometheus scrapes the single worker through its private metrics Service every
10 seconds. Porcupine samples the instance-wide compact queue once a minute.
The trigger uses the sum of pending and running units from each sample,
aggregated with a maximum rather than a sum across workers. It rejects samples
older than 120 seconds and failing scrape targets. Missing results cause a
scaler error, not a zero metric. For multiple workers, scrape individual
workers separately rather than using this load-balanced Service target.

Inspect the Prometheus query before removing the pause. Use a locally bound
port-forward if needed, not a public metrics endpoint.

```sh
kubectl -n porcupine-bench port-forward service/porcupine-prometheus 9090:9090
```

The exact query is in `scaledobject.yaml`. It should return one fresh value,
which may be zero. Enable scaling explicitly:

```sh
kubectl -n porcupine-bench annotate scaledobject porcupine-compactor autoscaling.keda.sh/paused-replicas-
kubectl -n porcupine-bench get deployment/porcupine-compactor,scaledobject,hpa -w
```

KEDA polls every 10 seconds at zero replicas. Any positive value activates a
runner. The HPA targets four outstanding units per replica, capped at two,
with a 120-second scale-down stabilization window. KEDA's separate cooldown
for scaling to zero is 120 seconds. These settings were tested once, not
tuned to a capacity objective. An HPA scale-in can interrupt a running unit;
the 75-second Pod termination grace is not a promise of completion. The
released binary waits five seconds during cancellation, and the queue lease
allows recovery. Pending counts also include delayed retries.

To stop the compactor for maintenance, pause the scaler at zero and wait for
all runner Pods to terminate before touching shared storage.

```sh
kubectl -n porcupine-bench annotate scaledobject porcupine-compactor autoscaling.keda.sh/paused-replicas=0 --overwrite
kubectl -n porcupine-bench wait --for=delete pod -l app.kubernetes.io/component=compactor --timeout=180s
```

Do not treat a paused runner as a normal operating state for a split worker.
After the maintenance operation, re-enable compaction. Scaling runner Pods
to zero does not release the underlying node or reduce its cloud bill.

## Restart and removal

For a planned restart, pause producers, verify expected events are visible, then
restart the StatefulSet. For split deployments, stop the runner pool before
a shared-storage recovery point or upgrade. Examine the logs for shutdown
errors and preserve the journal claim. Inspect readiness and delivery again after the restart. The
ConfigMap and Secret environment values are loaded at startup; restart only
when the new settings have been verified. See [draining hosted workers](../../docs/reference/shared-deployment.md#drain-a-worker).

Scaling to zero stops the pod but normally retains the journal PVC. Never
force-delete a worker while its old process could still be running and writing
that journal. Deleting the namespace or PVC can permanently destroy acknowledged
but not-yet-published data. Retain and drain the journal before removing it, and
review PostgreSQL/S3 backup requirements separately. The external database and
bucket are not managed or deleted by these manifests.
