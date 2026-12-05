# Kubernetes job runners

Status: proposed integration, not a released feature. This design depends on
[background jobs](background-jobs.md) and the work in
[PR #255](https://github.com/olup/porcupine/pull/255). The v0.33.1
[experimental K3s worker manifests](../../deployment/k8s/README.md) do not run
separate job runners.

## Placement

PostgreSQL remains the job queue. A Kubernetes controller selects how many
runner processes to start, not which project or period to process. The binary
claims work, renews leases and commits results using the same protocol as a
self-hosted runner. Do not put project owners, a second queue or Kubernetes API
calls on the capture path.

Start with one continuous dedicated runner Deployment after the roles and
runner commands are released. The capture/query worker enqueues work but does
not process jobs. The dedicated runner needs its own CPU and memory budget,
shared PostgreSQL and S3 credentials, and disposable scratch space. It does not
accept client HTTP traffic or need a persistent SQLite journal.

| Option | Proposed command | Scaling signal |
| --- | --- | --- |
| Dedicated Deployment | `porcupine serve --roles jobs` | Initially fixed replicas; later claimable + running units |
| KEDA ScaledJob | `porcupine job run --kinds compact --until-idle` | Claimable units only |

Choose the Deployment first for sustained traffic and to measure compaction
capacity. A ScaledJob is a better fit for intermittent work. A Pod can complete
several units and exit when none are immediately eligible. Kubernetes need not
interrupt busy Jobs as the queue drains. In the Deployment case, HPA may still
terminate a busy Pod; a graceful shutdown or lease expiry must permit recovery.

## Autoscaling contract

The draft phase 1 operator backlog report has a count of pending and running
units. Pending includes delayed retries, so it is not an exact signal for burst
scaling. The full report also includes catalog and worker information. Avoid
polling it frequently from multiple scalers.

Propose an instance-scoped, read-only operator operation that exposes a small
per-kind sample:

- Claimable units: pending and available now, or running with an expired lease,
  subject to the same project and tenant eligibility checks as a claim.
- Running units with an unexpired lease, and delayed retries separately.
- Oldest claimable age, oldest pending age and the sample's timestamp.

The corresponding Prometheus gauge must be instance-wide, not per worker.
Aggregate duplicate fresh samples with a maximum, never a sum. Stale or missing
samples are an error rather than a zero backlog. Do not give a scaler PostgreSQL
credentials or a general instance administrator credential. Add a dedicated
instance-only read permission through the same Huma HTTP/MCP authorization
contract and regenerate the CLI catalog. Project or tenant grants must not
authorize the operation.

Begin with one runner slot per Pod and a measured upper replica limit. For a
ready-only metric, use the KEDA ScaledJob strategy that accounts for Jobs still
waiting to start without deducting leased work twice. The threshold is one
claimable unit. Allow a cooldown and stabilization window for a Deployment
using claimable plus running units. A claim is still a race; an empty Job exit
is valid. On metric outage, preserve active Jobs and alert rather than creating
unbounded replicas.

See the KEDA [ScaledJob](https://keda.sh/docs/2.21/reference/scaledjob-spec/)
and [ScaledObject](https://keda.sh/docs/2.21/reference/scaledobject-spec/)
references for controller semantics. No KEDA configuration is validated yet.

## Credentials and termination

Use a dedicated namespace for runners and a service account with
`automountServiceAccountToken: false`. Runners do not need Kubernetes API
permissions. The KEDA controller needs only the workload permissions required
by its selected scaler and the namespace-scoped Secret reference for its
read-only metric credential. Do not share the application's database or S3
Secret with the scaler. Keep the metrics endpoint private and authenticate the
scaler's network path.

Keep lease ownership and output publication in PostgreSQL. Graceful termination
stops new claims. A cancelled or crashed attempt is retried after safe release
or lease expiry. The next attempt must not install output twice; the existing
commit witness and upload ledger govern recovery. A Job deletion must never
delete analytical S3 objects. Set a termination grace based on the runner's
actual shutdown behavior and measure recovery from SIGKILL.

## Acceptance tests

1. Deploy a merged/released image and verify its migrations and role contract.
2. Exercise two projects, including concurrent claims and a project deletion,
   while the capture worker continues to acknowledge durable events.
3. Test scale from zero, a burst, an empty queue and delayed retries. Validate
   the fresh claimable count and prove stale data cannot pretend to be zero.
4. Terminate a runner during preparation, upload and commit, including a lost
   commit reply. Verify row counts, active metadata, leases and cleanup scope.
5. Run capture-silent and q2 on a matched seed with one fixed runner and one
   burst-scaling configuration. Measure capture cutoff and visibility, query
   latency, active file slope under sustained accepted ingestion, PostgreSQL
   exchanges, resource use, startup and retry waste.

Only try an autoscaler after the dedicated runner keeps up with compaction
without harming capture. Scale-to-zero saves Pod resources, not the cost of
nodes that remain allocated. Node scaling and durable journal failover require
separate validation.
