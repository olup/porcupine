# Replaceable built-ins and the commercial control plane

Porcupine owns ingestion, storage, SQL, and project and tenant authorization. Self-hosted deployments include identity, management, and usage reporting. An external replacement can disable a complete built-in component through its documented contract. The commercial control plane belongs outside this repository and connects to the same authenticated operator API available to self-hosted deployments. [Hosted architecture](hosted-architecture.md)

## Identity and authorization server

The default `auth.mode: builtin` provides email OTP, upstream OIDC sign-in, OAuth with PKCE, and consent. Selecting `external` disables the built-in authorization server and uses access JWTs from a trusted issuer. Porcupine still binds the credential to the current project's tenant, enforces scopes, and checks deletion fences. Event identities created with `identify` remain part of the analytics service. Public ingestion keys and revocable native machine keys work in both modes. [External authentication](../reference/external-auth.md)

A commercial provisioner can authenticate with an external operator JWT carrying `instance:admin` or with a revocable native operator key. Each tenant service account and its keys are scoped to one project. An export admitted with an external human JWT has execution authority only until the token's original expiry. Each import request needs fresh authority; background import processing can use an explicit manifest-bound delegation capped at 24 hours. Permanent pipelines require a native machine key in external mode. [Provision a tenant](../hosting.md#provision-a-tenant-from-a-private-service) [Deferred work authorization](../reference/external-auth.md#native-machine-accounts-and-deferred-work)

## Durable import source storage

Historical imports select one immutable source store. The integrated standalone provider stores private files below the durable data directory. Selecting S3 replaces that local provider; hosted workers require shared S3. Neither provider stores event payloads in PostgreSQL or SQLite. The job store retains manifests, owned references, write intents, reservations, and progress.

A replacement must provide bounded immutable PUT with exact encoded length and SHA-256 verification; stable key/version references; scoped streaming reads; paginated inventory of objects, versions, and unfinished uploads; and idempotent deletion. Both whole-job inventory and efficient exact-intent inventory are required, so retiring one failed upload does not scan every artifact in the job. Scope binds immutable project, job, and upload generation identities. Caller file labels never determine object paths. A failed or interrupted PUT may have left an artifact, including when its successful response was lost, so inventory must find unregistered objects as well as registered references.

Local acknowledgement follows file fsync, a no-replace atomic installation, and parent-directory fsync. Temporary and orphan files stay within the owned namespace for cleanup. S3 acknowledgement follows durable immutable object storage. In either case Porcupine reopens and verifies the bounded encoded block, including gzip integrity and decoded checksum, before committing registration. Object storage success alone does not count as uploaded progress or event acceptance.

Cleanup fences new writes, waits for in-flight ownership to settle, inventories and deletes the exact namespace, then rescans after the provider's possible late-completion window. It retains a tombstone until that window closes and observes publication, delivery, and restore holds. Deleting one project must leave other namespaces untouched, including when the deleted project never initialized an analytical catalog.

The storage provider replaces only source byte durability and inventory. Porcupine continues to own authentication, source quotas, canonical manifests, parsing, scheduling, acceptance, proof publication, and cleanup decisions. See the [upload protocol](../reference/posthog-import.md).

## Operator usage contract

The operator-only `list-usage` operation returns paginated numerical reports across projects and tenants. Both profiles count newly retained events at the durable commit boundary. The consumer replaces prior report values with the current values and reconciles the usage epoch after a restore. The commercial controller owns prices, invoices, subscriptions, and spending caps. [Usage API](../reference/usage.md)

## Resumable tenant deletion

The operator-only `delete-tenant` operation commits an access fence and schedules resumable cleanup. The operator reads logical completion separately from physical-purge verification. Other tenants retain access. [Hosted deletion](hosted-architecture.md#deletion)

## Deferred work

Operator lifecycle notification webhooks and an administration frontend remain deferred. An external frontend would use the same API as the CLI and agents. Server-side issuer discovery, token introspection, and revocation lists remain optional extensions.
