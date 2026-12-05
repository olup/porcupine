# Experimental hosted worker on K3s

These manifests describe a single durable Porcupine worker running the released
`0.33.1` image on a private K3s cluster, with PostgreSQL on a separate machine
and analytical objects in S3. They are an experiment, not a supported Kubernetes
installation or a production-ready Helm chart. See the [hosted runtime
reference](../../docs/reference/shared-deployment.md) for storage, readiness,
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

## Run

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
  a transient withdrawal of its only endpoint during capture. The revised
  probe has not been load-tested. Liveness uses `/healthz`, not the
  PostgreSQL-dependent readiness endpoint. Startup allows up to three minutes to recover. The
  75-second termination grace includes HTTP shutdown, journal draining and
  cleanup; it is not a guarantee that every event was published.
- The metrics listener binds to the Pod's private IP from the downward API;
  v0.33.1 rejects a wildcard metrics bind. It is not published through the API
  ingress. Use
  `service/porcupine-metrics` port 9091 from a trusted in-cluster monitoring
  system, or a locally bound `kubectl port-forward` for measurements. Restrict
  cluster access to the metrics port.

This is a **single-worker** experiment; simply increasing replicas is not a
validated capacity or failover plan. Each worker requires its own durable journal
and sufficient local resources; all workers use matching shared settings and
pipeline keys. Plan the volume lifecycle before changing replica count.

## Restart and removal

For a planned restart, pause producers, verify expected events are visible, then
restart the StatefulSet. Examine the logs for shutdown errors and preserve the
journal claim. Inspect readiness and delivery again after the restart. The
ConfigMap and Secret environment values are loaded at startup; restart only
when the new settings have been verified. See [draining hosted workers](../../docs/reference/shared-deployment.md#drain-a-worker).

Scaling to zero stops the pod but normally retains the journal PVC. Never
force-delete a worker while its old process could still be running and writing
that journal. Deleting the namespace or PVC can permanently destroy acknowledged
but not-yet-published data. Retain and drain the journal before removing it, and
review PostgreSQL/S3 backup requirements separately. The external database and
bucket are not managed or deleted by these manifests.
