# Hosting options

Use the [quickstart](../../README.md#local-setup) to start a standalone instance. The release provides server images for Linux amd64 and arm64 and standalone CLI archives for macOS, Linux, and Windows. The server bundles its compatible DuckLake, HTTPFS, AWS, and PostgreSQL extensions.

The release overlay selects the tagged image and removes the source build. Keep it after `compose.yaml`. Set `PORCUPINE_IMAGE` to an explicit digest when pinning a deployment.

## Load an image without registry access

From the tagged checkout in the [quickstart](../../README.md#local-setup), download the archive for the Docker server's architecture and verify its checksum.

```sh
case "$(docker info --format '{{.Architecture}}')" in
  amd64|x86_64) PORCUPINE_RELEASE_ARCH=amd64 ;;
  arm64|aarch64) PORCUPINE_RELEASE_ARCH=arm64 ;;
  *) echo 'Unsupported release architecture' >&2; exit 1 ;;
esac
PORCUPINE_RELEASE_VERSION=$(cat VERSION)
PORCUPINE_RELEASE_ARCHIVE="porcupine-$PORCUPINE_RELEASE_VERSION-linux-$PORCUPINE_RELEASE_ARCH.tar.gz"
PORCUPINE_RELEASE_URL="https://github.com/olup/porcupine/releases/download/v$PORCUPINE_RELEASE_VERSION"
curl --fail --location --output "$PORCUPINE_RELEASE_ARCHIVE" "$PORCUPINE_RELEASE_URL/$PORCUPINE_RELEASE_ARCHIVE"
curl --fail --location --output SHA256SUMS "$PORCUPINE_RELEASE_URL/SHA256SUMS"
expected=$(awk -v name="$PORCUPINE_RELEASE_ARCHIVE" '$2 == name { print $1 }' SHA256SUMS)
actual=$(openssl dgst -sha256 "$PORCUPINE_RELEASE_ARCHIVE" | awk '{ print $NF }')
test -n "$expected" && test "$actual" = "$expected" || {
    echo 'Archive checksum mismatch' >&2
    exit 1
}
docker load -i "$PORCUPINE_RELEASE_ARCHIVE"
```

Transfer optional proxy images separately. Continue with the [local setup commands](../../README.md#local-setup) from the tagged checkout, starting at the first Compose command.

## Single Linux VM with HTTPS

Use your public hostname in the OAuth issuer and the proxy configuration. Run the native server under a supervisor with the API listener on loopback. This Caddy configuration forwards HTTPS traffic to the local API.

```caddyfile
analytics.example.com {
	reverse_proxy 127.0.0.1:8080 {
		header_up Host 127.0.0.1:8080
	}
}
```

Publish ports 80 and 443 on the proxy only. The fixed upstream Host preserves MCP's loopback-host check. Set `trusted_proxies` to the actual proxy address if it runs in another container or behind a CDN. If using Docker, put the proxy and server on the same private network. Use the server's service name as the upstream and keep the same forwarded Host. See [container setup](configuration.md#container-setup).

## Persistent storage and resources

The image runs as UID/GID 65532. Named volumes initialize from its writable `/data` directory. For bind mounts, give this user read access to private configuration and write access to data. Follow the [standalone storage rules](../storage.md#local-files-or-s3).

The default Compose server has a 2 GiB container memory limit. Two CPU cores and 2 GiB are the resource budget used for local architecture tests, not a hosted capacity guarantee. Leave additional memory for the operating system, Docker, and a proxy. A 4 GiB VM provides more headroom for a small deployment. Measure your event sizes, active projects, concurrent queries, and maintenance before choosing capacity.

DuckDB's memory setting applies to each resident project engine. Native allocations, SQLite and the Go heap also contribute to container memory. Hosted workers apply a [shared memory budget](shared-deployment.md#worker-memory-budget) to engines and their in-memory Parquet caches. Standalone S3 deployments with more than four engines close the idle engine with the largest cache when the caches together exceed four times the engine memory setting. Durable accepted work retries after restart.

Native resource settings are deployment controls. The configuration file uses `ducklake.memory_mb`, `ducklake.threads`, `ducklake.max_open_projects` and `ducklake.maintenance_interval`. An explicit value overrides the profile default.

| Setting | Standalone default | Hosted default | Accepted range |
| --- | --- | --- | --- |
| `PORCUPINE_DUCKLAKE_MEMORY_MB` | 512 MiB | 256 MiB | 64 through 32,768 MiB per resident project engine |
| `PORCUPINE_DUCKLAKE_THREADS` | 2 | 1 | 1 through 4 per engine |
| `PORCUPINE_DUCKLAKE_MAX_OPEN_PROJECTS` | 4 | 64 | 1 through 64 resident engines |
| `PORCUPINE_DUCKLAKE_QUERY_OWNED_METADATA` | Hosted only | true when Parquet cache is enabled | true or false. Requires hosted shared storage and a nonzero cache when enabled. |
| `PORCUPINE_DUCKLAKE_QUERY_PARQUET_CACHE_MB` | Hosted only | Automatic (up to 65,536 MiB per worker) | 0 through 65,536 MiB on [disposable scratch storage](shared-deployment.md#hosted-query-caches); 0 disables |
| `PORCUPINE_DUCKLAKE_QUERY_PARQUET_CACHE_PERCENT` | Hosted only | 60% of available scratch disk at startup | 1 through 90; used only when the MiB setting is unset |
| `PORCUPINE_DUCKLAKE_MAINTENANCE_INTERVAL` | 2 seconds | [Hosted maintenance](ducklake-cleanup.md#hosted-profile) | 1 second through 24 hours |
| `PORCUPINE_ACCEPTANCE_FLUSH_INTERVAL` | Hosted only | 30 seconds durable, 2 seconds buffered | 1 through 30 seconds |
| `PORCUPINE_ACCEPTANCE_ADAPTIVE_FLUSH` | Hosted durable direct writer only | false | true or false |
| `PORCUPINE_HOSTED_FLUSH_CONCURRENCY` | Hosted only | 8 per worker | 1 through 16 |

These ranges validate configuration; they are not safe combined sizing recommendations. Keep the total engine budgets below the host's available memory with room for other allocations.

Standalone defaults favor a few query-heavy projects. [Hosted defaults](shared-deployment.md#resident-project-engines) keep many active projects resident on a small worker, at the cost of less memory and one thread for each query.

Use the [hosted flush budget](shared-deployment.md#size-hosted-flush-concurrency) to size PostgreSQL connections, worker memory, and CPU together.

Maintenance flushes small inlined writes and compacts files concurrently with serialized event projection. See the [compaction policy and measurements](../design/ducklake-maintenance-soak.md) and [history cleanup settings](ducklake-cleanup.md#deployment-policy).

The default image puts managed analytical state under `/data/ducklake`. The `PORCUPINE_DUCKLAKE_DIR` setting selects that directory. Size the disk for [standalone queue limits](reliability.md#acceptance-and-queue-limits) plus receipts, SQLite overhead and WAL, snapshots, temporary work, and Parquet history.

See [retention and deletion](../storage.md#retention-and-deletion), [receipt pruning](receipts.md#bounded-receipts), and [readiness and delivery checks](instance-status.md#verify-delivery-before-routing-traffic).

### Interactive query ceilings

See the [query settings](configuration.md#interactive-query-ceilings) for deployment defaults and ranges, [tenant budgets](tenants.md#interactive-query-limits) for effective limits and permissions, and [worker supervision](shared-deployment.md#native-timeouts-and-worker-supervision) for hosted timeouts, reservations, and quarantine.

## Optional destinations

See the separate [S3 destination settings](configuration.md#configuration-sections) and [secret mounts](configuration.md#secrets-and-container-paths).

## Backups and upgrades

Follow the [backup guide](../backup-and-restore.md) and the [upgrade procedure for your version](../hosting.md#upgrade).
