# Feature flags

A feature flag belongs to a project. A flag can enable a feature for a percentage
of users, select a variant, or return a JSON payload. Use the management API,
CLI, or MCP to change the rules. Both browser SDKs evaluate them through
`POST /flags/?v=2`.

## Roll out a flag

Create an active flag in a mixed project. This command enables the new checkout
for 10% of visitors whose SDK sends `plan: "pro"`.

```sh
porcupine put-feature-flag --id PROJECT_ID --key new-checkout --body '{
  "active": true,
  "groups": [
    {
      "rollout_percentage": 10,
      "properties": [{"key":"plan","operator":"exact","value":"pro"}]
    }
  ]
}'
```

Filters within a group must all match. Groups run in order. If a visitor
matches the filters but falls outside a rollout, the evaluator moves on to the
next group. Set `early_exit: true` to stop there and return false. An empty group
matches everyone at 100%. A flag with zero groups is off.

Add a `variants` array with a `key` and `rollout_percentage` for each variant.
Use weights that total 100 for complete coverage. A group's optional `variant`
selects that variant for every matching visitor in its rollout. Add a `payloads`
object keyed by variant or by `"true"` for a boolean flag. Keep payloads public.

Read definitions with `list-feature-flags --id PROJECT_ID`. Replace a definition
with `put-feature-flag` and `"active": false` to pause it. Use
`delete-feature-flag --id PROJECT_ID --key new-checkout` to remove it. Reading
requires `management:read` and changes require `management:write` on that project.

## Evaluate in the browser

With `@porcupine/browser`, enabling `feature_flags` replaces the default
server-assigned daily cookieless pseudonym with a distinct ID for both
evaluation and analytics capture. Without a supplied ID, the SDK generates a
random in-memory ID for each client. A new client after a page reload gets a new
ID. Supply a stable ID from your app to keep flag assignments and analytics
identity consistent across page loads.

```js
import { init } from '@porcupine/browser'

const analytics = init(projectIngestionKey, {
  api_host: porcupineOrigin,
  feature_flags: {
    distinct_id: user.id,
    person_properties: { plan: user.plan }
  }
})

await analytics.ready()
if (analytics.isFeatureEnabled('new-checkout')) {
  showNewCheckout()
}
```

With PostHog JS, use the Porcupine `api_host`, the mixed project's public
ingestion key, and an identified or local-ID browser profile. Set
`advanced_disable_flags: false` and keep the other compatibility settings.
Supply targeting properties with `setPersonPropertiesForFlags` and read the
updated values when `onFeatureFlags` runs. See the
[PostHog browser profiles](reference/compatibility.md#configure-browser-capture).

The endpoint accepts the project key as `api_key` or `token`, a `distinct_id`
of at most 255 UTF-8 bytes, optional `person_properties`, and optional
`flag_keys` to select flags. Use a unique visitor or user ID. The shared
`$posthog_cookieless` sentinel cannot assign individual rollouts. The response
contains the evaluated flags, with enabled state, variant, and payload when
applicable. Reading a flag value can emit a separate `$feature_flag_called`
exposure event. Each accepted exposure counts toward live analytics usage.
Flag evaluation requests themselves do not count as live analytics events.

On hosted workers, server-side clients can also evaluate flags. A legacy
access key for one explicit mixed project can be supplied as the body token.
An API service key or access token can be supplied in the Authorization Bearer
header without a body token. These credentials must grant `events:write` on
exactly one project; wildcard and multi-project credentials are not accepted.
Server-only projects require an authenticated API bearer credential and never
accept browser keys. Standalone evaluation continues to accept public mixed
project keys only. Do not expose server credentials to browser clients.

This implementation covers classic PostHog distinct-ID rollouts and the
supported property filters. Targeting uses the properties supplied in that
request. Group and cohort rules, saved profile lookups, and experiment reporting
are outside this contract. Browser-supplied IDs and properties can be changed by
the caller. Enforce permissions in the application backend.

## Rule changes and cache

Porcupine stores project definitions in the control database. Each edit commits
the definitions and increments their revision in the same transaction.

In standalone mode, one indexed query checks the browser key and project
status and reads the current rules revision. Up to 128 project snapshots are
cached; a cache miss or revision change loads the definitions in one query.
The next evaluation sees committed edits, credential revocations, and deletion
fences.

Hosted workers use the shared capture authority cache and keep up to 128
project flag snapshots in memory, including projects without flags. A warm
evaluation reads neither PostgreSQL nor the analytics store. First-seen
credentials and projects load their authority and definitions from PostgreSQL.
Flag edits, credential changes, and project or tenant fences notify workers
in the same transaction. The committing worker invalidates its cache before
returning; other workers invalidate on notification and recheck the durable
version every 30 seconds as a fallback. Evaluation fails closed on a known
listener disconnect or when the last successful version check started over
33 seconds ago. A worker rechecks the authority generation and credential
expiry before returning an evaluation.

The browser SDKs fetch flags at startup. Reads use the SDK's loaded values
until the next fetch. Call `reloadFeatureFlags()` to refresh an open page.
Each project can store up to 64 flags and 64 KiB of definitions.
