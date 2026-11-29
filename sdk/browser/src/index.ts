import { buildMetadata, exception } from './exceptions.js'

export interface BrowserOptions {
  api_host: string
  /** Queue one $pageview during browser init. Defaults to true. */
  capture_pageview?: boolean
  /** Capture window errors and unhandled promise rejections. Defaults to false. */
  capture_exceptions?: boolean
  /** Load flags at startup. Defaults to false. Pass a context to supply an initial identity. */
  feature_flags?: boolean | FeatureFlagContext
  build_id?: string
  release?: string
}

export type CloudBrowserOptions = Omit<BrowserOptions, 'api_host'>
export type FeatureFlagValue = boolean | string
export type FeatureFlagPayload = null | boolean | number | string | FeatureFlagPayload[] | { [key: string]: FeatureFlagPayload }

export interface FeatureFlagContext {
  /** Omit to generate an anonymous ID for this client. */
  distinct_id?: string
  person_properties?: Readonly<Record<string, unknown>>
}

export interface BrowserClient {
  /** Return whether the event entered the local queue. */
  capture(event: string, properties?: Readonly<Record<string, unknown>>): boolean
  /** Return whether the exception entered the local queue. */
  captureException(error: unknown): boolean
  getFeatureFlag(key: string): FeatureFlagValue | undefined
  isFeatureEnabled(key: string): boolean | undefined
  /** Read the decoded payload without tracking an exposure. */
  getFeatureFlagPayload(key: string): FeatureFlagPayload | undefined
  /** Wait for the current evaluation. Resolves false if it fails or is superseded. */
  ready(): Promise<boolean>
  /** Re-evaluate the current context, sharing any active request for it. */
  reloadFeatureFlags(): Promise<boolean>
  /**
   * Replace the evaluation context and reload. Omit the context to switch to a new anonymous ID.
   * Throws synchronously for an invalid ID or properties that cannot be serialized as JSON.
   */
  setFeatureFlagContext(context?: FeatureFlagContext): Promise<boolean>
  /** Drop pending events and stop this client. */
  disable(): void
}

const maxBatchEvents = 20
const maxBatchBytes = 48 * 1024
const maxKeepaliveBytes = 64 * 1024
const maxQueueEvents = 200
const maxQueueBytes = 256 * 1024
const maxEventAgeMs = 120_000
const flushDelayMs = 1_000
const requestTimeoutMs = 10_000
const maxRetries = 3
const maxRetryDelayMs = 30_000
const retryJitterMs = 250
const quotaCooldownMs = 60_000
const maxExceptionsPerWindow = 10
const exceptionWindowMs = 60_000
const browserEvents = new Set(['$pageview', '$pageleave', '$autocapture', '$screen', '$exception', '$feature_flag_called'])
const cookieless = '$posthog_cookieless'

type Flag = { value: FeatureFlagValue; payload?: string }
type FlagSnapshot = { flags: Map<string, Flag>; requestId: string; partial: boolean }

type QueuedEvent = { json: string; bytes: number; expiresAt: number }
type RetryBatch = { count: number; retries: number }

type Delivery =
  | { kind: 'idle' }
  | { kind: 'scheduled'; timer: ReturnType<typeof setTimeout> }
  | { kind: 'sending'; controller: AbortController }
  | { kind: 'disabled' }

type Outcome = 'accepted' | 'refused' | 'quota' | 'retry'

function browserEndpoint(apiHost: string, path: string, search = ''): string {
  const message = 'api_host must be an absolute HTTP(S) base URL without credentials, a query, or a fragment'
  let url: URL
  try {
    url = new URL(apiHost)
  } catch {
    throw new TypeError(message)
  }
  if (!['http:', 'https:'].includes(url.protocol) || url.username || url.password || url.href.includes('?') || url.href.includes('#')) {
    throw new TypeError(message)
  }
  url.pathname = url.pathname.replace(/\/+$/, '') + path
  url.search = search
  return url.href
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
}

function flagSnapshot(value: unknown): FlagSnapshot | undefined {
  if (!isRecord(value) || !isRecord(value.flags) || typeof value.requestId !== 'string' ||
      typeof value.errorsWhileComputingFlags !== 'boolean') return undefined
  const flags = new Map<string, Flag>()
  for (const [key, flag] of Object.entries(value.flags)) {
    if (!isRecord(flag) || flag.key !== key || typeof flag.enabled !== 'boolean' ||
        (flag.variant !== undefined && typeof flag.variant !== 'string')) return undefined
    const payload = isRecord(flag.metadata) && typeof flag.metadata.payload === 'string'
      ? flag.metadata.payload
      : undefined
    flags.set(key, { value: flag.enabled ? (flag.variant ?? true) : false, payload })
  }
  return { flags, requestId: value.requestId, partial: value.errorsWhileComputingFlags }
}

function eventUUID(): string {
  const bytes = crypto.getRandomValues(new Uint8Array(16))
  bytes[6] = (bytes[6] & 0x0f) | 0x40
  bytes[8] = (bytes[8] & 0x3f) | 0x80
  const hex = Array.from(bytes, byte => byte.toString(16).padStart(2, '0')).join('')
  return [hex.slice(0, 8), hex.slice(8, 12), hex.slice(12, 16), hex.slice(16, 20), hex.slice(20)].join('-')
}

function retryAfter(value: string | null): number | undefined {
  if (!value) return undefined
  if (/^\d+$/.test(value)) return Number(value) * 1_000
  const date = Date.parse(value)
  return Number.isFinite(date) ? Math.max(0, date - Date.now()) : undefined
}

function isCount(value: unknown): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0
}

function acknowledgment(value: unknown, count: number): Outcome {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return 'retry'
  if ('code' in value && (value.code === 'ingestion_budget_exceeded' || value.code === 'exception_ingestion_budget_exceeded' || value.code === 'ingestion_suspended')) {
    return 'quota'
  }
  if ('quota_limited' in value) {
    if (!Array.isArray(value.quota_limited) || !value.quota_limited.every(item => typeof item === 'string' && item.length > 0)) {
      return 'retry'
    }
    if (value.quota_limited.length > 0) return 'quota'
  }
  if (!('status' in value) || value.status !== 1 || !('durability' in value) || 'code' in value || 'error' in value) {
    return 'retry'
  }
  if (value.durability === 'buffered' && 'received' in value && value.received === count) {
    return 'accepted'
  }
  if (
    value.durability === 'durable' &&
    'accepted' in value && isCount(value.accepted) &&
    'duplicates' in value && isCount(value.duplicates) &&
    'identity_ignored' in value && value.identity_ignored === 0 &&
    value.accepted + value.duplicates === count
  ) {
    return 'accepted'
  }
  return 'retry'
}

/** Initialize capture against Porcupine Cloud. */
export function initCloud(publicKey: string, options?: CloudBrowserOptions): BrowserClient {
  return init(publicKey, { ...options, api_host: 'https://api.getporcupine.eu' })
}

export function init(publicKey: string, options: BrowserOptions): BrowserClient {
  if (typeof publicKey !== 'string' || !/^pc_ci_[a-zA-Z0-9_-]{1,128}$/.test(publicKey)) {
    throw new TypeError('A public pc_ci_ ingestion key is required')
  }
  const endpoint = browserEndpoint(options?.api_host, '/batch/')
  const flagsEndpoint = options.feature_flags ? browserEndpoint(options.api_host, '/flags/', '?v=2') : undefined
  const encoder = new TextEncoder()
  const keyJson = JSON.stringify(publicKey)
  const envelopeBytes = encoder.encode(batchBody('2000-01-01T00:00:00.000Z', '')).length
  const pageWindow = typeof window === 'undefined' ? undefined : window
  const pageDocument = typeof document === 'undefined' ? undefined : document
  let pendingEvents = 0
  let pendingBytes = 0
  let enabled = true
  const analytics = deliveryQueue({ keepaliveBytes: maxBatchBytes, maxEvents: maxQueueEvents, maxBytes: maxQueueBytes })
  const exceptions = deliveryQueue({
    keepaliveBytes: maxKeepaliveBytes - maxBatchBytes,
    maxEvents: maxQueueEvents / 2,
    maxBytes: maxQueueBytes / 2,
  })
  const buildId = buildMetadata(options.build_id)
  const release = buildMetadata(options.release)
  let exceptionWindowEnds = 0
  let exceptionCount = 0
  let capturingException = false
  let distinctId = cookieless
  let flagsBody = ''
  let snapshot: FlagSnapshot | undefined
  let flagRequest: { controller: AbortController; result: Promise<boolean> } | undefined
  let flagResult = Promise.resolve(false)
  const exposures = new Map<string, Map<string, Set<FeatureFlagValue>>>()

  function reloadFeatureFlags(): Promise<boolean> {
    if (!flagsEndpoint || !enabled) return Promise.resolve(false)
    if (flagRequest) return flagRequest.result
    const controller = new AbortController()
    const body = flagsBody
    flagResult = Promise.resolve().then(() => loadFlags(flagsEndpoint, controller, body))
    flagRequest = { controller, result: flagResult }
    return flagResult
  }

  async function loadFlags(url: string, controller: AbortController, body: string): Promise<boolean> {
    if (controller.signal.aborted) return false
    const timeout = setTimeout(() => controller.abort(), requestTimeoutMs)
    try {
      const response = await fetch(url, {
        method: 'POST',
        headers: { 'Content-Type': 'text/plain' },
        body,
        credentials: 'omit',
        referrerPolicy: 'no-referrer',
        redirect: 'error',
        signal: controller.signal,
      })
      if (!response.ok) {
        void response.body?.cancel().catch(() => {})
        return false
      }
      const next = flagSnapshot(await response.json())
      if (controller.signal.aborted || !next) return false
      snapshot = next
      return true
    } catch {
      return false
    } finally {
      clearTimeout(timeout)
      if (flagRequest?.controller === controller) flagRequest = undefined
    }
  }

  function setFeatureFlagContext(context?: FeatureFlagContext): Promise<boolean> {
    if (!flagsEndpoint || !enabled) return Promise.resolve(false)
    const nextId = context?.distinct_id ?? eventUUID()
    if (typeof nextId !== 'string' || !nextId.trim() || nextId === cookieless || encoder.encode(nextId).length > 255) {
      throw new TypeError('The feature flag distinct ID must be a non-blank identifier up to 255 bytes')
    }
    const properties = context?.person_properties
    if (properties !== undefined && !isRecord(properties)) throw new TypeError('person_properties must be an object')
    const nextBody = JSON.stringify({ api_key: publicKey, distinct_id: nextId, person_properties: properties })
    if (nextBody === flagsBody) return reloadFeatureFlags()
    flagRequest?.controller.abort()
    flagRequest = undefined
    snapshot = undefined
    distinctId = nextId
    flagsBody = nextBody
    return reloadFeatureFlags()
  }

  function readFlag(key: string): Flag | undefined {
    const flag = snapshot?.flags.get(key)
    if (!flag || !snapshot) return undefined
    let flags = exposures.get(distinctId)
    if (!flags) exposures.set(distinctId, flags = new Map())
    let values = flags.get(key)
    if (!values) flags.set(key, values = new Set())
    if (!values.has(flag.value) && capture('$feature_flag_called', {
      $feature_flag: key,
      $feature_flag_response: flag.value,
      $feature_flag_request_id: snapshot.requestId,
    })) values.add(flag.value)
    return flag
  }

  function getFeatureFlag(key: string): FeatureFlagValue | undefined {
    return readFlag(key)?.value ?? (snapshot && !snapshot.partial ? false : undefined)
  }

  function isFeatureEnabled(key: string): boolean | undefined {
    const value = getFeatureFlag(key)
    return value === undefined ? undefined : value !== false
  }

  function getFeatureFlagPayload(key: string): FeatureFlagPayload | undefined {
    const payload = snapshot?.flags.get(key)?.payload
    if (payload === undefined) return undefined
    try {
      return JSON.parse(payload)
    } catch {
      return undefined
    }
  }

  function batchBody(sentAt: string, events: string): string {
    return `{"api_key":${keyJson},"sent_at":"${sentAt}","batch":[${events}]}`
  }

  function deliveryQueue({ keepaliveBytes, maxEvents, maxBytes }: { keepaliveBytes: number; maxEvents: number; maxBytes: number }) {
    const queue: QueuedEvent[] = []
    let queueBytes = 0
    let delivery: Delivery = { kind: 'idle' }
    let retryBatch: RetryBatch | undefined
    let notBefore = 0

    function discard(count: number): void {
      const removed = queue.splice(0, count)
      pendingEvents -= removed.length
      for (const entry of removed) {
        queueBytes -= entry.bytes + 1
        pendingBytes -= entry.bytes + 1
      }
    }

    function discardExpired(now: number): number {
      let count = 0
      for (const entry of queue) {
        if (entry.expiresAt > now) break
        count++
      }
      discard(count)
      return count
    }

    function flush(): void {
      if (delivery.kind === 'scheduled') clearTimeout(delivery.timer)
      else if (delivery.kind !== 'idle') return
      delivery = { kind: 'idle' }
      const now = performance.now()
      const expired = discardExpired(now)
      if (retryBatch) {
        retryBatch.count -= expired
        if (retryBatch.count <= 0) retryBatch = undefined
      }
      if (queue.length === 0) return
      if (now < notBefore) {
        // Wake for expiration even when the server asks for a much longer wait.
        const delay = Math.ceil(Math.min(notBefore, queue[0].expiresAt) - now)
        delivery = { kind: 'scheduled', timer: setTimeout(flush, delay) }
        return
      }
      if (retryBatch) {
        const { count, retries } = retryBatch
        retryBatch = undefined
        void send(count, retries)
        return
      }
      let count = 0
      let bytes = envelopeBytes
      for (const entry of queue) {
        bytes += entry.bytes + (count === 0 ? 0 : 1)
        if (count === maxBatchEvents || bytes > maxBatchBytes) break
        count++
      }
      if (count > 0) void send(count, 0)
    }

    function scheduleFlush(): void {
      if ((delivery.kind !== 'idle' && delivery.kind !== 'scheduled') || queue.length === 0) return
      if (performance.now() < notBefore) {
        if (delivery.kind === 'idle') flush()
      } else if (queue.length >= maxBatchEvents || queueBytes + envelopeBytes >= maxBatchBytes) {
        flush()
      } else if (delivery.kind === 'idle') {
        delivery = { kind: 'scheduled', timer: setTimeout(flush, flushDelayMs) }
      }
    }

    function finish(count: number, retries: number, outcome: Outcome, retryAfterMs: number): void {
      if (delivery.kind === 'disabled') return
      const now = performance.now()
      if (outcome === 'quota') {
        notBefore = now + Math.max(quotaCooldownMs, retryAfterMs)
      } else if (outcome === 'retry') {
        const backoff = 1_000 * 2 ** retries + Math.floor(Math.random() * retryJitterMs)
        const delay = Math.max(backoff, retryAfterMs)
        notBefore = now + delay
        if (retries < maxRetries && delay <= maxRetryDelayMs) {
          retryBatch = { count, retries: retries + 1 }
        }
      }
      if (!retryBatch) discard(count)
      delivery = { kind: 'idle' }
      scheduleFlush()
    }

    async function send(count: number, retries: number): Promise<void> {
      const controller = new AbortController()
      delivery = { kind: 'sending', controller }
      const timeout = setTimeout(() => controller.abort(), requestTimeoutMs)
      let outcome: Outcome
      let retryAfterMs = 0
      try {
        const batch = queue.slice(0, count).map(entry => entry.json).join(',')
        const body = batchBody(new Date().toISOString(), batch)
        const response = await fetch(endpoint, {
          method: 'POST',
          headers: { 'Content-Type': 'text/plain' },
          body,
          credentials: 'omit',
          referrerPolicy: 'no-referrer',
          redirect: 'error',
          keepalive: encoder.encode(body).length <= keepaliveBytes,
          signal: controller.signal,
        })
        retryAfterMs = retryAfter(response.headers.get('Retry-After')) ?? 0
        if (response.status === 200) {
          outcome = acknowledgment(await response.json(), count)
        } else {
          void response.body?.cancel().catch(() => {})
          outcome = response.status === 408 || response.status === 429 || response.status >= 500
            ? 'retry'
            : 'refused'
        }
      } catch {
        outcome = 'retry'
      } finally {
        clearTimeout(timeout)
      }
      finish(count, retries, outcome, retryAfterMs)
    }

    function enqueue(entry: QueuedEvent): boolean {
      if (queue.length >= maxEvents || queueBytes + entry.bytes + 1 > maxBytes) return false
      queue.push(entry)
      queueBytes += entry.bytes + 1
      pendingEvents++
      pendingBytes += entry.bytes + 1
      scheduleFlush()
      return true
    }

    function disable(): void {
      const previous = delivery
      delivery = { kind: 'disabled' }
      retryBatch = undefined
      discard(queue.length)
      if (previous.kind === 'sending') previous.controller.abort()
      if (previous.kind === 'scheduled') clearTimeout(previous.timer)
    }

    return { enqueue, flush, disable }
  }

  function flush(): void {
    analytics.flush()
    exceptions.flush()
  }

  function hasSpace(): boolean {
    return enabled && pendingEvents < maxQueueEvents && pendingBytes < maxQueueBytes
  }

  function capture(event: string, properties: Readonly<Record<string, unknown>> = {}): boolean {
    if (!hasSpace() || typeof event !== 'string' || event.length > 500 || !event.trim() || encoder.encode(event).length > 500) return false
    if ((event.startsWith('$') && !browserEvents.has(event)) || !properties || typeof properties !== 'object' || Array.isArray(properties)) {
      return false
    }
    const timestamp = new Date().toISOString()
    let json: string
    try {
      const props: Record<string, unknown> = { __proto__: null, ...properties }
      // The PostHog endpoint treats this field as another credential.
      delete props.token
      if (typeof props.toJSON === 'function') delete props.toJSON
      json = JSON.stringify({ event, uuid: eventUUID(), distinct_id: distinctId, timestamp, properties: props })
    } catch {
      return false
    }
    if (json.length + envelopeBytes > maxBatchBytes) return false
    const bytes = encoder.encode(json).length
    if (!hasSpace() || bytes + envelopeBytes > maxBatchBytes || pendingBytes + bytes + 1 > maxQueueBytes) return false
    const destination = event === '$exception' ? exceptions : analytics
    return destination.enqueue({ json, bytes, expiresAt: performance.now() + maxEventAgeMs })
  }

  function queueException(error: unknown, location?: Parameters<typeof exception>[1]): boolean {
    if (capturingException || !hasSpace()) return false
    const now = performance.now()
    if (now >= exceptionWindowEnds) {
      exceptionWindowEnds = now + exceptionWindowMs
      exceptionCount = 0
    }
    if (exceptionCount >= maxExceptionsPerWindow) return false

    capturingException = true
    try {
      const queued = capture('$exception', {
        $exception_list: [exception(error, location)],
        $exception_build_id: buildId,
        $exception_release: release,
      })
      if (queued) exceptionCount++
      return queued
    } catch {
      return false
    } finally {
      capturingException = false
    }
  }

  function captureException(error: unknown): boolean {
    return queueException(error)
  }

  function onError(event: ErrorEvent): void {
    if (event.error == null && !event.message) return
    queueException(event.error ?? event.message, {
      filename: event.filename, lineno: event.lineno, colno: event.colno,
    })
  }

  function onUnhandledRejection(event: PromiseRejectionEvent): void {
    queueException(event.reason)
  }

  function onVisibilityChange(): void {
    if (pageDocument?.visibilityState === 'hidden') flush()
  }

  function disable(): void {
    enabled = false
    flagRequest?.controller.abort()
    flagRequest = undefined
    flagResult = Promise.resolve(false)
    snapshot = undefined
    exposures.clear()
    analytics.disable()
    exceptions.disable()
    pageWindow?.removeEventListener('error', onError)
    pageWindow?.removeEventListener('unhandledrejection', onUnhandledRejection)
    pageWindow?.removeEventListener('pagehide', flush)
    pageDocument?.removeEventListener('visibilitychange', onVisibilityChange)
  }

  if (flagsEndpoint) setFeatureFlagContext(isRecord(options.feature_flags) ? options.feature_flags : undefined)
  if (options.capture_exceptions === true) {
    pageWindow?.addEventListener('error', onError)
    pageWindow?.addEventListener('unhandledrejection', onUnhandledRejection)
  }
  pageWindow?.addEventListener('pagehide', flush)
  pageDocument?.addEventListener('visibilitychange', onVisibilityChange)
  if (pageWindow && pageDocument && options.capture_pageview !== false) capture('$pageview')

  return {
    capture, captureException, disable, getFeatureFlag, getFeatureFlagPayload, isFeatureEnabled,
    ready: () => flagResult, reloadFeatureFlags, setFeatureFlagContext,
  }
}
