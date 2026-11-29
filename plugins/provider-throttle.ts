import { Plugin } from "@opencode/plugin"
import { createServer, type IncomingMessage, type ServerResponse } from "node:http"
import { Readable } from "node:stream"
import fs from "node:fs"
import path from "node:path"

// Throttling reverse proxy for a single provider.
//
// Starts a local HTTP server inside the OpenCode server process and rewrites
// ONLY this provider's endpoint to point at it. The proxy forwards every
// request byte-for-byte to the real upstream, but allows at most `LIMIT`
// in-flight upstream requests; anything beyond that queues FIFO until a slot
// frees. A slot is held until the upstream response body has been fully
// streamed back (or, after a client abort, until the upstream itself finishes
// draining) — which matches how the gateway counts concurrent requests.
//
// Client aborts do NOT abort the upstream request: the gateway keeps counting
// an abandoned generation until its backend finishes, so aborting would leave
// ghost slots at the gateway and cause spurious "rate limit exceeded" 429s.
// Instead the proxy drains the upstream silently and releases the slot when
// the gateway-side request really completes.
//
// Gateway 429s (max_parallel_requests) are retried INSIDE the proxy with
// backoff: after a service restart the gateway keeps counting killed streams
// for minutes, and OpenCode's own retry budget (3 attempts, ~instant) cannot
// outlive that window. The proxy retries transparently for up to
// THROTTLE_BUDGET_MS before forwarding the 429.
//
// Other providers are untouched: their baseURL is never rewritten and no hook
// or transform is registered for them.

const PROVIDER_ID = "metacentrum"
const LIMIT = 4
const QUEUE_TIMEOUT_MS = 55 * 60 * 1000
const RETRY_MS = 2000
const RETRY_GIVE_UP_MS = 120000

// Bump whenever handler/gate code changes: on reload the plugin rebinds the
// proxy listener (and swaps the gate) so new code goes live without a server
// restart. Old listeners are orphaned (left bound but idle) instead of closed,
// because closing can kill in-flight upstream streams and leave ghost slots
// at the gateway.
const CODE_VERSION = 6
// Client-side patience for response headers. Queueing inside the proxy can
// legitimately delay headers far beyond the 5-minute default, so give the
// client an hour.
const HEADER_TIMEOUT_MS = 60 * 60 * 1000
// Proxy-side cap on upstream time-to-headers: recycles the slot if the
// gateway accepts a request but never answers, instead of pinning it for an
// hour.
const UPSTREAM_HEADER_TIMEOUT_MS = 10 * 60 * 1000
// Cap on how long a drained (client-abandoned) upstream stream may keep its
// slot; a safety net against generations that never end.
const DRAIN_CAP_MS = 15 * 60 * 1000
// How long the proxy keeps retrying gateway 429s before forwarding one.
const THROTTLE_BUDGET_MS = 15 * 60 * 1000
// First backoff step; doubles per attempt, capped at 60s.
const THROTTLE_BACKOFF_MS = 5000
const THROTTLE_BACKOFF_MAX_MS = 60000

const LOG_FILE = path.join(
  process.env.XDG_DATA_HOME ?? `${process.env.HOME}/.local/share`,
  "opencode",
  "log",
  "provider-throttle.log",
)

function log(message: string) {
  try {
    fs.mkdirSync(path.dirname(LOG_FILE), { recursive: true })
    fs.appendFileSync(LOG_FILE, `${new Date().toISOString()} ${message}\n`)
  } catch {
    // logging must never break the proxy
  }
}

const HOP_BY_HOP = new Set([
  "host",
  "connection",
  "keep-alive",
  "proxy-authenticate",
  "proxy-authorization",
  "te",
  "trailer",
  "transfer-encoding",
  "upgrade",
  "expect",
  "content-length",
])

class Gate {
  active = 0
  waiters: Array<{ wake: () => void; timer: ReturnType<typeof setTimeout> }> = []
  constructor(readonly limit: number) {}
  tryAdmit(): boolean {
    if (this.active < this.limit) {
      this.active++
      return true
    }
    return false
  }
  /** Queue a waiter. Returns its cancel function (resolves `false`). */
  enqueue(resolve: (admitted: boolean) => void, timeoutMs: number): () => void {
    const entry = {} as { wake: () => void; timer: ReturnType<typeof setTimeout> }
    entry.wake = () => {
      // Permit TRANSFER: the finishing request's slot moves to this waiter,
      // so `active` must not change here.
      clearTimeout(entry.timer)
      resolve(true)
    }
    entry.timer = setTimeout(() => {
      const index = this.waiters.indexOf(entry)
      if (index >= 0) {
        this.waiters.splice(index, 1)
        resolve(false)
      }
    }, timeoutMs)
    this.waiters.push(entry)
    return () => {
      const index = this.waiters.indexOf(entry)
      if (index >= 0) {
        this.waiters.splice(index, 1)
        clearTimeout(entry.timer)
        resolve(false)
      }
    }
  }
  release(): void {
    const next = this.waiters.shift()
    if (next) next.wake()
    else if (this.active > 0) this.active--
  }
}

const once = (fn: () => void) => {
  let done = false
  return () => {
    if (!done) {
      done = true
      fn()
    }
  }
}

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms))

const isLoopback = (url: string) =>
  /^https?:\/\/(127\.0\.0\.1|localhost|\[::1\])([:/]|$)/.test(url)

export default Plugin.define({
  id: "provider-throttle",
  async setup(ctx: any) {
    const providerID: string = ctx.options?.provider ?? PROVIDER_ID
    const limit: number = Number(ctx.options?.limit ?? LIMIT)

    // One proxy per provider per process, shared across plugin instances
    // (locations) and config reloads.
    const g = globalThis as any
    const key = `__opencode_provider_throttle_${providerID}`
    const state: any = (g[key] ??= {
      version: CODE_VERSION,
      codeVersion: CODE_VERSION,
      gate: new Gate(limit),
      server: undefined,
      port: 0,
      upstream: undefined,
    })
    // A code update replaces the gate so a stale instance (old accounting
    // rules) cannot survive a plugin reload.
    if (state.version !== CODE_VERSION) {
      state.version = CODE_VERSION
      state.gate = new Gate(limit)
    }

    const proxyURL = () => `http://127.0.0.1:${state.port}/${providerID}`

    if (!state.server || state.codeVersion !== CODE_VERSION) {
      // Rebind on code changes so updated handler logic goes live on reload.
      // The previous listener is deliberately NOT closed: closing it could
      // kill in-flight upstream streams and leave ghost slots at the gateway.
      const server = createServer((req: IncomingMessage, res: ServerResponse) => {
        // An escaped exception here would take the whole OpenCode server down.
        handle(req, res, state, providerID, limit).catch((error) => {
          log(`handler failure path=${req.url} ${error}`)
          try {
            res.destroy()
          } catch {}
        })
      })
      server.on("clientError", (_error, socket) => socket.destroy())
      await new Promise<void>((resolve, reject) => {
        server.once("error", reject)
        server.listen(0, "127.0.0.1", () => resolve())
      })
      state.server = server
      state.port = (server.address() as any).port
      state.codeVersion = CODE_VERSION
      log(`listening on 127.0.0.1:${state.port}/${providerID} limit=${limit} code=v${CODE_VERSION}`)
    }

    // Point the provider at the proxy. Replays of this transform always read
    // the source definition, so `state.upstream` keeps the real endpoint.
    // Providers may not be registered yet while plugins are activating, so a
    // retry loop forces registry rebuilds until the rewrite sticks.
    const attempt = async (): Promise<boolean> => {
      let redirected = false
      await ctx.provider.transform((editor: any) => {
        const record = editor.get(providerID)
        if (!record) return
        const source = record.provider?.settings?.baseURL
        if (!source) return
        if (!state.upstream) {
          if (isLoopback(String(source))) {
            log(`refusing loopback upstream (${source}); not redirecting`)
            return
          }
          state.upstream = String(source).replace(/\/+$/, "")
        }
        editor.update(providerID, (provider: any) => {
          const settings = { ...(provider.settings ?? {}) }
          if (settings.baseURL !== proxyURL()) settings.baseURL = proxyURL()
          // The plugin owns this value: a manual config setting would be
          // overridden again on the next registry rebuild.
          if (settings.headerTimeout !== HEADER_TIMEOUT_MS) settings.headerTimeout = HEADER_TIMEOUT_MS
          provider.settings = settings
        })
        redirected = true
      })
      return redirected
    }

    let installed = false
    const install = async () => {
      if (installed) return true
      installed = await attempt()
      if (installed) {
        await ctx.provider.reload()
        log(
          `installed for ${providerID} -> ${proxyURL()} ` +
            `(limit ${limit}, headerTimeout ${HEADER_TIMEOUT_MS / 60000}m)`,
        )
      }
      return installed
    }

    await install()
    let retryTimer: ReturnType<typeof setInterval> | undefined
    let giveUpTimer: ReturnType<typeof setTimeout> | undefined
    if (!installed) {
      retryTimer = setInterval(() => {
        void install().catch((error) => log(`retry failed: ${error}`))
      }, RETRY_MS)
      giveUpTimer = setTimeout(() => {
        if (retryTimer) clearInterval(retryTimer)
        if (!installed) log(`gave up redirecting ${providerID} after ${RETRY_GIVE_UP_MS}ms`)
      }, RETRY_GIVE_UP_MS)
    }

    // Belt and braces: also redirect on every model request, in case a
    // request is built before the registry replays the transform. If the
    // transform has not captured the upstream yet, this request's endpoint
    // (still the real one) is captured instead.
    await ctx.session.hook(
      "model.request",
      (event: any) => {
        const current: string | undefined = event.baseURL
        if (!state.upstream) {
          if (!current || isLoopback(current)) return
          state.upstream = String(current).replace(/\/+$/, "")
          log(`captured upstream from model.request: ${state.upstream}`)
        }
        event.baseURL = proxyURL()
      },
      { providerID },
    )

    return () => {
      if (retryTimer) clearInterval(retryTimer)
      if (giveUpTimer) clearTimeout(giveUpTimer)
    }
  },
})

async function handle(
  req: IncomingMessage,
  res: ServerResponse,
  state: any,
  providerID: string,
  limit: number,
) {
  const started = Date.now()
  const prefix = `/${providerID}`
  const url = req.url ?? ""
  if (!url.startsWith(`${prefix}/`)) {
    res.writeHead(404)
    res.end()
    return
  }
  const suffix = url.slice(prefix.length)
  const throttled = !["GET", "HEAD", "OPTIONS"].includes(req.method ?? "")
  const session = (req.headers["x-opencode-session"] as string | undefined) ?? "-"

  // Buffer the request body first: queueing must not hold a slot or trickle
  // a half-sent body towards the provider. The buffered body also enables
  // transparent 429 retries.
  const chunks: Buffer[] = []
  try {
    for await (const chunk of req) chunks.push(chunk as Buffer)
  } catch (error) {
    // Client aborted while still sending the body; nothing to forward.
    log(`body abort session=${session} path=${suffix} ${error}`)
    res.destroy()
    return
  }
  const body = Buffer.concat(chunks)

  // Track client departure from the earliest moment: the throttle-retry loop
  // and the queue wait both need to know when the client is gone. Only the
  // response side is a reliable death signal — `req` emits `close` as soon as
  // its body has been read, which happens on every request.
  const markClientGone = () => {
    if (!res.writableEnded) clientGone = true
  }
  res.on("close", markClientGone)
  res.on("error", markClientGone)

  let holding = false
  let upstreamStatus = 0
  let clientGone = false
  let throttleAttempts = 0
  let drainTimer: ReturnType<typeof setTimeout> | undefined

  const releaseSlot = () => {
    if (!holding) return
    holding = false
    if (throttled) state.gate.release()
  }
  const finish = once(() => {
    if (drainTimer) clearTimeout(drainTimer)
    releaseSlot()
    log(
      `release session=${session} active=${state.gate.active}/${limit} ` +
        `queued=${state.gate.waiters.length} held=${Date.now() - started}ms ` +
        `status=${upstreamStatus || "none"} attempts=${throttleAttempts + 1} path=${suffix}`,
    )
  })

  // Acquire a gate slot (immediately or FIFO-queued). Returns false when the
  // client left before a slot opened.
  const acquireSlot = async (attempt: number): Promise<boolean> => {
    if (!throttled) return true
    if (!state.gate.tryAdmit()) {
      const admitted = await new Promise<boolean>((resolve) => {
        const onClose = () => {
          if (!res.writableEnded) cancel()
        }
        const cancel = state.gate.enqueue((value: boolean) => {
          req.off("close", onClose)
          resolve(value)
        }, QUEUE_TIMEOUT_MS)
        req.once("close", onClose)
      })
      if (!admitted) return false
    }
    holding = true
    log(
      `admit session=${session} active=${state.gate.active}/${limit} ` +
        `queued=${state.gate.waiters.length} attempt=${attempt} path=${suffix}`,
    )
    return true
  }

  const controller = new AbortController()

  let upstreamRes: Response | undefined
  let errorBody: Buffer | undefined
  let throttleDeadline = 0

  for (;;) {
    if (clientGone) {
      finish()
      return
    }
    if (!(await acquireSlot(throttleAttempts + 1))) {
      log(`abandon session=${session} queued=${state.gate.waiters.length} path=${suffix} (client left the queue)`)
      if (!res.headersSent) {
        res.writeHead(503)
        res.end()
      } else res.destroy()
      return
    }

    // Recycle the slot if the upstream accepts the request but never answers;
    // the client's own (1h) header timeout is far too slow to free it.
    const headerTimer = setTimeout(() => controller.abort(), UPSTREAM_HEADER_TIMEOUT_MS)
    try {
      upstreamRes = await fetch(`${state.upstream}${suffix}`, {
        method: req.method,
        headers: requestHeaders(req),
        body: throttled && req.method !== "GET" && req.method !== "HEAD" ? body : undefined,
        signal: controller.signal,
        redirect: "manual",
      })
    } finally {
      clearTimeout(headerTimer)
    }
    upstreamStatus = upstreamRes.status

    errorBody = undefined
    if (upstreamRes.status >= 400) {
      // Peek at error bodies so the exact gateway limit shows up in the log,
      // and keep the bytes so the response can still be forwarded verbatim.
      errorBody = await peekBody(upstreamRes)
      log(
        `upstream error session=${session} status=${upstreamRes.status} ` +
          `body=${(errorBody?.toString("utf8") ?? "").replace(/\s+/g, " ").slice(0, 400) || "(none)"}`,
      )
    }

    if (!(upstreamRes.status === 429 && throttled)) break

    // The gateway is throttling us (typically ghost slots after a restart).
    // Retry here — transparently — instead of burning OpenCode's tiny retry
    // budget on backoff delays that are far too short for the ghost window.
    throttleAttempts++
    throttleDeadline ||= Date.now() + THROTTLE_BUDGET_MS
    const delay = Math.min(THROTTLE_BACKOFF_MAX_MS, THROTTLE_BACKOFF_MS * 2 ** (throttleAttempts - 1))
    if (Date.now() + delay > throttleDeadline) {
      log(
        `throttle budget exhausted session=${session} attempts=${throttleAttempts} path=${suffix}; forwarding the 429`,
      )
      break
    }
    log(`throttled session=${session} attempt=${throttleAttempts} retry in ${delay}ms path=${suffix}`)
    releaseSlot()
    await sleep(delay)
    if (clientGone) {
      finish()
      return
    }
    // loop: re-acquire a slot and re-send the buffered request
  }
  if (!upstreamRes) return

  // Forward the response. Error bodies were already buffered during the peek.
  const out: Record<string, string> = {}
  upstreamRes.headers.forEach((value, name) => {
    if (!HOP_BY_HOP.has(name)) out[name] = value
  })
  res.writeHead(upstreamRes.status, out)
  res.socket?.setNoDelay(true)

  if (errorBody) {
    res.end(errorBody)
    releaseSlot()
    finish()
    return
  }
  if (!upstreamRes.body) {
    res.end()
    releaseSlot()
    finish()
    return
  }

  const upstream = Readable.fromWeb(upstreamRes.body as any)
  upstream.on("end", () => {
    releaseSlot()
    finish()
  })
  upstream.on("error", (error) => {
    log(`stream error session=${session} path=${suffix} ${error}`)
    releaseSlot()
    finish()
    if (!clientGone) {
      try {
        res.destroy()
      } catch {}
    }
  })

  // The client left early (interrupt, timeout, death): keep consuming the
  // upstream so the gateway sees a completed request and frees its own
  // accounting — aborting here is what creates ghost slots and 429 waves.
  let drainStarted = false
  const startDrain = () => {
    if (drainStarted) return
    drainStarted = true
    clientGone = true
    log(`drain session=${session} active=${state.gate.active}/${limit} status=${upstreamStatus} path=${suffix}`)
    drainTimer = setTimeout(() => {
      log(`drain timeout session=${session} path=${suffix}`)
      controller.abort()
    }, DRAIN_CAP_MS)
    try {
      upstream.unpipe(res)
    } catch {}
    upstream.resume()
  }

  res.on("close", () => {
    if (!res.writableEnded) startDrain()
  })
  res.on("error", () => {
    // Transport error on our side of the socket: same as the client leaving.
    startDrain()
  })

  if (clientGone) startDrain()
  else upstream.pipe(res)
}

function requestHeaders(req: IncomingMessage): Record<string, string> {
  const headers: Record<string, string> = {}
  for (const [name, value] of Object.entries(req.headers)) {
    if (HOP_BY_HOP.has(name)) continue
    // Pass requests uncompressed so bodies stream through unmodified.
    headers[name] = name === "accept-encoding" ? "identity" : (value as string)
  }
  return headers
}

/** Read up to 64 KiB of an error response body for logging/forwarding. */
async function peekBody(upstreamRes: Response): Promise<Buffer | undefined> {
  try {
    const contentType = upstreamRes.headers.get("content-type") ?? ""
    if (!upstreamRes.body || !/json|text/i.test(contentType)) return undefined
    const parts: Buffer[] = []
    let bytes = 0
    for await (const chunk of upstreamRes.body) {
      parts.push(chunk as Buffer)
      bytes += (chunk as Buffer).length
      if (bytes >= 65536) break
    }
    return Buffer.concat(parts)
  } catch {
    return undefined
  }
}
