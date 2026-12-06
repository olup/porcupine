# Kubernetes job runners

Status: experimental integration, not a supported Kubernetes distribution.
The released v0.38.0 [hosted background jobs](background-jobs.md) and
[private metrics](../reference/observability.md#hosted-background-jobs)
supply the roles and queue signals. The
[experimental K3s manifests](../../deployment/k8s/README.md) include
an optional KEDA integration tested on 6 December 2026. The test showed
scale-out and intermittent scale-to-zero, but missed the capture and
sustained file-growth objectives.

## Placement

PostgreSQL remains the job queue. A Kubernetes controller selects how many
runner processes to start, not which project or period to process. The binary
claims work, renews leases and commits results using the same protocol as a
self-hosted runner. Do not put project owners, a second queue or Kubernetes API
calls on the capture path.

The capture/query worker enqueues compaction units but does not execute them
when started with `--roles capture,query`. A jobs-only runner needs its own
CPU and memory budget, shared PostgreSQL and S3 configuration, and disposable
scratch space. It has no serving HTTP listener or persistent SQLite journal.

| Option | Released command | Scaling signal |
| --- | --- | --- |
| Dedicated Deployment | `porcupine serve --roles jobs` | Pending plus running units (tested with KEDA) |
| KEDA ScaledJob | `porcupine job run --kinds compact --until-idle` | Claimable units (proposed, not tested) |

A ScaledJob may fit intermittent work better. A Pod can complete several units
and exit when none are immediately eligible. The command can return even when
delayed retries or another runner's leases remain. In the Deployment case, the
HPA can terminate a busy Pod; graceful shutdown or lease expiry must permit
recovery.

## Autoscaling signal

The v0.38.0 queue metrics include pending units, running units with unexpired
leases, oldest pending age and active data files by project. Pending includes
delayed retries and expired running leases. Each serving worker refreshes the
sample once a minute. A failed read leaves the previous sample and timestamp
unchanged. These are instance-wide values, not per-worker counters.

The tested Prometheus query takes the maximum of pending plus running compact
units across fresh, healthy worker targets. Do not sum duplicate instance
samples. A sample older than 120 seconds, a failed scrape or no sample causes
an empty result. KEDA was configured to report that as a trigger error,
rather than silently treating it as no debt. The worker was stopped for the
missing-source smoke; KEDA reported `TriggerError` and kept zero runners.
This did not test an outage with live runners.

Counting running units avoids declaring idle as soon as work is claimed.
It does not prevent scale-in from interrupting an in-flight unit. The
experiment used one concurrent unit per replica, four outstanding units per
replica as the HPA target, activation above zero, 10-second polling while
at zero, and 120-second cooldown and scale-down stabilization. The maximum
of two replicas was imposed by the small test node, not a measured
recommendation.

The released operator API provides a fresh backlog report including worker
and catalog information. Avoid polling it frequently from several
autoscalers. A more precise scaler signal would distinguish units claimable
now, leased units and delayed retries. Claim eligibility should use the same
project and tenant fences as the actual queue claim. Oldest claimable age
and a timestamp would make a ScaledJob integration easier to reason about.

Pending counts alone cannot size the pool. Expose eligible compaction debt
in bytes, unit arrival and completion rates, unit duration and observed file
creation and retirement rates. A tentative runner recommendation is arriving
units/second × mean unit duration / concurrent slots per runner, bounded by
CPU, memory, S3 and the PostgreSQL statement budget. A candidate scale-out gate is positive file-debt growth over ten minutes
or oldest pending age above 120 seconds, provided capture still meets its
99.9% target and the resource budgets permit another runner. These thresholds
need a sizing experiment. These are proposed
signals, not released controls.

## Experiment: WAW1, 6 December 2026

The cluster used K3s v1.37.3+k3s1 on two 2 vCPU / 4 GiB VMs and a third
matching VM running native PostgreSQL 16 outside Kubernetes. The worker had
a 2 CPU / 2 GiB limit and a local-path journal PVC. The generator VM ran
KEDA v2.21.1, Prometheus v3.16.0, the control plane and the load driver.
Each of the two possible runner Pods had a 1 CPU / 1 GiB limit. This is not
an isolated compaction CPU pool: runner activity can compete with the
generator and the control plane.

The full archive seed contained 103 projects, 106,945,000 events and 5,431
active data files. The capture-silent run offered 1,000 events/s across 100
projects for 30 minutes, following a one-minute warm-up. The autoscaler
was paused at zero until about three measured minutes had passed, then
enabled. The first observation already had 92 pending units before traffic began.

| Measurement | Observed |
| --- | --- |
| Time from unpause to first ready runner and claim | About 9.1 s, 10 s sample resolution |
| Peak / median ready runners while active | 2 / 2 |
| Capture acknowledged by cutoff | 1,776,414 / 1,800,000 (98.690%) |
| Loaded-project file-count change while runners active | +30.62 files/min |
| Other-project file-count change while runners active | -18.04 files/min |
| PostgreSQL statements/s while runners active | 14.99 (observer excluded) |
| Active files at seed / last pre-cutoff sample / final sample | 5,431 / 7,501 / 5,446 |
| First zero runner replica observation after cutoff | +220 s |
| Queue rows completed / attempts at final observation | 1,266 / 1,495 |

The controller started a runner within the first 10-second observation
after unpause and reached two soon after. Existing backlog makes this an
activation measurement, not a bound on detection time for new work.
Capture missed the 99.9% objective, and loaded-project files kept growing
while runners were active. Falling file counts in other projects masked
some of that growth. After capture stopped, the scheduler continued to
enqueue eligible groups, reactivating the runner pool after zero-replica
intervals. At the end of a 20-minute drain both sampled and fresh queue
counts were zero, but one runner remained. The test did not verify 120
seconds of simultaneous empty queue and zero replicas. Do not claim
terminal idle convergence or sustainable compaction capacity from this
single run.

Raw evidence: `artifacts/k3s-keda-2026-12-06/runs/20261206T064921637009Z-keda-1k/`
(not in the repository). The experiment used a Prometheus signal only.
It did not compare triggers against PostgreSQL polling, oldest-age scaling,
or a KEDA ScaledJob. Retain colocated compaction as the default.

## Credentials and termination

Runners do not need Kubernetes API permissions. Set
`automountServiceAccountToken: false`. The tested runner mounts a private
JSON configuration Secret rather than resolving database and S3 credentials
from its environment. KEDA resolves target environment values even for
the Prometheus trigger, but the trigger itself does not use application
credentials. The upstream KEDA controller role still has Secret access.
Review and restrict that role and the metrics network path for a shared
cluster. The experiment used a private cluster and no public metrics
listener.

Keep lease ownership and output publication in PostgreSQL. The v0.38.0
jobs process waits five seconds on cancellation; a terminated attempt
can recover through its 45-second lease. The existing commit witness and
upload ledger govern recovery. A Kubernetes Job deletion must never delete
analytical S3 objects.

## Remaining validation

1. Test two projects, including concurrent claims and project deletion,
   while the worker continues to acknowledge durable events.
2. Exercise delayed retries, stale metrics with active runners and multiple
   workers. Test a ScaledJob against a claimable count.
3. Terminate a runner during preparation, upload and commit, including a lost
   commit reply. Verify row counts, active metadata, leases and cleanup scope.
4. Measure a fixed runner and a scaled pool with dedicated runner hardware on
   matched seeds. Verify the capture objective and sustainable file slope
   before choosing a replica target.

Scaling Pod replicas to zero saves Pod resources, not the cost of an
allocated node. Node scaling and durable journal failover require separate
validation.
