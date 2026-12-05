# Hosted design and verification archive

These records describe their original commits, test fixtures, and decisions. The archive preserves the hosted notes as of commit `f42a1bc` with updated links. For deployment instructions and release status, use [Hosted runtime](../../reference/shared-deployment.md).

| Earlier source | Current guidance | Archived evidence |
| --- | --- | --- |
| Hosted architecture phase plan | [Hosted architecture and journal inventory](../hosted-architecture.md#standalone-journal-inventory) | [Original decisions](hosted-architecture-decisions.md) |
| Hosted profile composition | [Worker configuration](../../reference/shared-deployment.md#configuration) | [Composition and fixture coverage](hosted-profile-composition.md) |
| Buffered acceptance component | [Live admission and shutdown](../hosted-architecture.md#live-admission-and-shutdown) | [Admission-only benchmark and prototype notes](buffered-acceptance.md) |
| Hosted native recovery | [Commit and publication](../hosted-architecture.md#flush-and-publication) | [Recovery staging](hosted-native-recovery.md), [live publication handoff](hosted-publication-handoff.md), [PostgreSQL publication handoff](pipeline-publication-handoff.md) |
| Hosted native registry | [Journal and registry responsibilities](../hosted-architecture.md#standalone-journal-inventory) | [Registry staging](hosted-native-registry.md) |
| Hosted native imports and upload integration | [Imports and mutations](../hosted-architecture.md#imports-and-mutations) | [Native import staging](hosted-native-imports.md), [upload integration](hosted-import-uploads.md) |
| Hosted maintenance fence and restore drill | [Recovery and retention](../hosted-architecture.md#recovery-and-retention) | [Maintenance experiment](hosted-maintenance-fence.md), [fixture and provider checks](hosted-restore-drill.md) |
| Tenant deletion | [Deletion](../hosted-architecture.md#deletion) | [Original ownership and fence decisions](tenant-deletion.md) |
| Usage contract | [Usage](../hosted-architecture.md#usage), [operator metrics and API](../../reference/usage.md) | [Original contract and acceptance cost](usage-contract.md) |
| Hosted buffered visibility and economics | [Live admission and shutdown](../hosted-architecture.md#live-admission-and-shutdown) | [Visibility, crash loss, and outage fixture](hosted-buffered-visibility.md), [S3 request measurements](hosted-economics.md), [v0.15.0 flush baseline](hosted-flush-cost.md) |
| Owner-routed deployment and compute plans | [Hosted storage and coordination](../hosted-architecture.md) | [Shared deployment proposal](shared-deployment-design.md), [SaaS and separate compute](saas-and-compute-plans.md) |
| v0.14 review | [Roadmap](../../roadmap.md) | [Review follow-up](review-v0.14.md) |
| Hosted query-owned metadata | [Query-owned metadata design](../query-owned-metadata.md) | [Prototype and v0.33.0 restart evidence](query-owned-metadata-evidence.md) |
