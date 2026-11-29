# PostHog SDK compatibility

The supported SDK test matrix pins `posthog-js` 1.447.3 and `posthog-node` 5.63.1. Porcupine accepts event capture from these SDKs. Its query, management and MCP interfaces use Porcupine’s own contracts. [Tested behaviors and known gaps](../../compat/matrix.json)

## Configure browser capture

Install `posthog-js@1.447.3` in your application. Create a `mixed` project and use its public ingestion key in the browser. Copy the [profile definitions](../../compat/profiles.mjs) into your application and choose the mode you need. Browser ingestion accepts any origin by default. [Restrict browser origins](configuration.md#browser-ingestion)

```js
import posthog from 'posthog-js'
import { cookielessProfile } from './profiles.mjs'

posthog.init(projectIngestionKey, {
  ...cookielessProfile,
  api_host: porcupineOrigin,
  opt_out_useragent_filter: false
})
posthog.capture('article_opened', { section: 'news' })
```

Set `porcupineOrigin` to your instance origin, for example `https://analytics.example.com`. The cookieless profile disables autocapture and browser storage. Porcupine derives a project-specific daily pseudonym when the SDK sends the cookieless sentinel. To link a returning browser at login, choose `identifiedBrowserProfile` and call `posthog.identify()`. For backend events, use the Node profile or the [native ingestion endpoint](native-and-segment-ingestion.md). [Identity and privacy](../data-and-identity.md)

To opt in to flag evaluation with a unique visitor ID, see [feature flags](../feature-flags.md#evaluate-in-the-browser).

## Configure backend capture

For a mixed project, install `posthog-node@5.63.1` and copy the same [profile definitions](../../compat/profiles.mjs) into your application. Set `PORCUPINE_URL` to the instance origin and `PORCUPINE_WRITE_KEY` to the project's public ingestion key.

```js
import { PostHog } from 'posthog-node'
import { nodeProfile } from './profiles.mjs'

const analytics = new PostHog(process.env.PORCUPINE_WRITE_KEY, {
  ...nodeProfile,
  host: process.env.PORCUPINE_URL
})
analytics.capture({ distinctId: 'user-7', event: 'article_published' })
await analytics.flush()
await analytics.shutdown()
```

For a backend using private service credentials or a `server_only` project, use the [native ingestion endpoint](native-and-segment-ingestion.md#send-native-events).

## Cookieless product default

The supported cookieless profile is exported as `cookielessProfile` in
`compat/profiles.mjs`. The default keeps anonymous capture free of browser storage. To link activity at login, use the opt-in identified profile with `person_profiles: "identified_only"`; it requires persistent IDs.

`browser.cookieless-no-storage` runs the real SDK in isolated Chromium contexts.
It verifies successful CORS responses and stored daily pseudonyms for repeated
events, reload, fresh same-UA context, different UA and a separate project. It
also checks empty cookies/localStorage/sessionStorage and removed IP/correlation
fields. Deterministic Go tests cover next-day rotation, restart stability,
midnight transaction ordering, clock rollback, trusted proxies and atomic failure.
See the [identity design](../data-and-identity.md#cookieless-by-default).

## Event timestamps

PostHog live capture uses the first valid `sent_at` from the event, the batch
envelope, the `sent_at` query parameter, or the `_` query parameter, in that order.
The browser and Node SDKs send an RFC 3339 string in the batch envelope. Query
parameters can carry Unix epoch milliseconds. Use epoch milliseconds for `_`.

When both `timestamp` and `sent_at` are valid, Porcupine adds their difference
(`timestamp - sent_at`) to the server receipt time. Otherwise, a nonnegative
integer `offset` subtracts that many milliseconds from receipt time. If neither
hint applies, Porcupine uses the event timestamp when present or receipt time
when absent. Set `properties.$ignore_sent_at` to `true` to use the client timestamp
directly. If the result is more than 23 hours ahead of receipt time, Porcupine
uses receipt time.

For queryable events, `context.client_timestamp` holds the original client
timestamp and `context.sent_at` holds the selected send time as supplied. If all
send times are unreadable, Porcupine keeps the first supplied text value up to
128 bytes. The same limit applies to the original client timestamp.
Cookieless events retain both fields. Read the client timestamp with
`json_extract_string(context, '$.client_timestamp')`. Retries with the same UUID
keep the first accepted timestamp and context. Historical imports retain their
original event timestamps.

## Optional country lookup

Porcupine can derive a country for browser capture when the operator configures a local
database. Set `$geoip_disable` to `true` on an event to skip the lookup. The country code
is in `context.geoip.country_code`. [Eligibility and privacy](../data-and-identity.md#optional-country-lookup)

## Test coverage and limitations

The matrix covers browser feature flag evaluation, Node retry deduplication, a browser batch with gzip, persistent-ID and reset behavior, cookie-free browser capture, identified capture, page-leave beacon delivery, clock correction, and offline queuing in Chromium. Browser retries after HTTP errors, independent new-tab sessions, and XHR transport remain outside the tested contract. Autocapture, replay, surveys, group updates and general aliasing are outside the supported profile. Review the [compatibility matrix](../../compat/matrix.json) before changing your SDK configuration.

With `capture_pageleave` and `request_batching` enabled, `posthog-js` sends
`$pageleave` and pending events through `navigator.sendBeacon` on page exit.
`/e/`, `/i/v0/e/`, `/capture/`, and `/batch/` accept this
[base64 form encoding](native-and-segment-ingestion.md#base64-form-encoding).
The browser reports whether it queued a beacon. To see server-side refusals,
check [ingestion rejection metrics](observability.md#read-the-dashboard).

For fixture provenance, test commands, and SDK upgrade checks, see [SDK compatibility tests](../design/sdk-compatibility-tests.md).
