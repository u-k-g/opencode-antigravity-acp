import { describe, expect, test } from "bun:test"
import { Effect } from "effect"
import type { AcpProcessOptions, AcpPromptResult } from "../src/acp-client.js"
import { resolvePluginConfig } from "../src/config.js"
import { TEXT_ONLY_HANDOFF_HEADER } from "../src/history-sanitizer.js"
import { SessionBridgeManager } from "../src/session-bridge.js"
import { deferred, waitFor, waitUntil } from "./_helpers/async.js"
import { createFakeProc, type FakeProc, type FakeProcOverrides } from "./_helpers/fake-proc.js"
import { createMockCtx } from "./_helpers/mock-ctx.js"
import { readAllParts } from "./_helpers/stream.js"

const DIR = "/tmp/acp-bridge-reliability-test"
const user = (text: string) => ({ role: "user" as const, content: [{ type: "text" as const, text }] })

const baseOptions = {
  readPreamble: () => undefined,
  discoverAgyMcps: () => [],
  readUsageDbBaseline: () => undefined,
  readUsageDbDeltaWithCursor: () => undefined,
} as const

function makeContext() {
  return createMockCtx({ sessionContext: () => Effect.succeed([]) }).ctx
}

function makeProcFactory(configure: (opts: AcpProcessOptions, index: number) => FakeProcOverrides) {
  const procs: FakeProc[] = []
  const optionList: AcpProcessOptions[] = []
  const createProc = (opts: AcpProcessOptions) => {
    const index = procs.length
    const extra = configure(opts, index)
    const proc = createFakeProc({ opts, ...extra })
    procs.push(proc)
    optionList.push(opts)
    return proc
  }
  return { procs, optionList, createProc }
}

describe("bridge reliability phases", () => {
  test("wedged session/cancel escalates to closeSessionConfirmed -> proc kill and clean next turn", async () => {
    const procs: FakeProc[] = []
    const createProc = (opts: AcpProcessOptions) => {
      const index = procs.length
      const proc = createFakeProc({
        opts,
        sessionId: `acp-wedged-${index}`,
        onPrompt: () => (index === 0 ? new Promise<AcpPromptResult>(() => {}) : { stopReason: "end_turn" }),
        closeSessionConfirmed: async () => index !== 0,
      })
      procs.push(proc)
      return proc
    }
    const bridge = new SessionBridgeManager(makeContext(), DIR, undefined, {
      ...baseOptions,
      createProc,
      cancelSettleTimeoutMs: 30,
      cancelCloseTimeoutMs: 30,
      settlingPromptTimeoutMs: 30,
    })
    try {
      const lm = bridge.createLanguageModel("gemini-4-neon")
      const sid = "ses-wedged-cancel"
      const { stream } = await lm.doStream({
        headers: { "x-opencode-session-id": sid },
        prompt: [user("hang forever")],
      } as any)
      const reader = stream.getReader()
      const firstParts: any[] = []
      const reading = (async () => {
        for (;;) {
          const { done, value } = await reader.read()
          if (done) break
          firstParts.push(value)
        }
      })()
      await waitUntil(() => procs[0]?.promptCalls.length === 1)
      const started = Date.now()
      await bridge.handleInterrupt(sid, "Stop")
      // Stop closes the host stream promptly, without waiting for the settle window.
      await reading
      expect(Date.now() - started).toBeLessThan(500)
      expect(firstParts.some((p) => p.type === "error")).toBe(true)
      expect(procs[0].cancelCalls).toEqual(["acp-wedged-0"])

      await waitUntil(() => procs[0].disposed === true, 1500)
      expect(procs[0].closeSessionConfirmedCalls).toEqual(["acp-wedged-0"])
      expect(procs[0].isClosed).toBe(true)
      const session = (bridge as any).sessions.get(sid)
      expect(session.proc).toBeUndefined()
      expect(session.acpSessionId).toBeUndefined()
      expect(session.pendingFreshHandoff).toBe(true)

      const next = await lm.doStream({
        headers: { "x-opencode-session-id": sid },
        prompt: [user("next")],
      } as any)
      const nextParts = await readAllParts(next.stream)
      expect(nextParts.at(-1)?.finishReason?.unified).toBe("stop")
      expect(procs).toHaveLength(2)
      expect(procs[1].promptCalls).toHaveLength(1)
      expect(JSON.stringify(nextParts)).not.toContain("previous request is still running")
    } finally {
      await bridge.disposeAll()
    }
  })

  test("session/new MCP preload timeout retries once with oc-only relay; eager names match oc2", async () => {
    const sessionParams: any[] = []
    const f = makeProcFactory((opts) => ({
      sessionId: "acp-preload",
      onPrompt: async () => ({ stopReason: "end_turn" }),
      newSession: async (params) => {
        sessionParams.push(params)
        if (sessionParams.length === 1) {
          throw new Error("MCP server preload timed out: context deadline exceeded")
        }
        return { sessionId: "acp-preload-ok" }
      },
    }))
    const bridge = new SessionBridgeManager(makeContext(), DIR, undefined, {
      ...baseOptions,
      pluginConfig: resolvePluginConfig(
        { mcpPassthroughMode: "manual", passthroughMcpServers: ["figma"], eagerMcpServers: ["oc"] },
        {},
      ),
      createProc: f.createProc,
    })
    try {
      bridge.updateAvailableMcpServers([["figma", { type: "local", command: ["figma-mcp"] }]])
      const lm = bridge.createLanguageModel("gemini-4-neon")
      const { stream } = await lm.doStream({
        headers: { "x-opencode-session-id": "ses-preload" },
        prompt: [user("hello")],
      } as any)
      const parts = await readAllParts(stream)
      expect(parts.at(-1)?.finishReason?.unified).toBe("stop")
      expect(f.procs).toHaveLength(1)
      expect(sessionParams).toHaveLength(2)
      const firstNames = sessionParams[0].mcpServers.map((s: any) => s.name)
      const secondNames = sessionParams[1].mcpServers.map((s: any) => s.name)
      expect(firstNames).toContain("figma")
      expect(firstNames).toContain("oc")
      expect(secondNames).toEqual(["oc"])
      expect(sessionParams[1].eagerMcpServers).toEqual(["oc"])
      expect(bridge.getState("ses-preload").connected).toBe(true)

      const eager = (bridge as any).eagerMcpServersForLaunch(
        [
          { type: "http", name: "oc2", url: "http://127.0.0.1/x", headers: [] },
          { type: "local", name: "figma", command: ["figma-mcp"] },
        ],
        "oc2",
      )
      expect(eager).toEqual(["oc2"])
    } finally {
      await bridge.disposeAll()
    }
  })

  test("handleSessionRevert escalates to proc kill when closeSessionConfirmed fails; stale exit/work cannot clobber", async () => {
    const f = makeProcFactory((_opts, index) => ({
      sessionId: `acp-revert-${index}`,
      onPrompt: async () => ({ stopReason: "end_turn" }),
      closeSessionConfirmed: async () => false,
    }))
    const storage = new Map<string, unknown>()
    const ctx = createMockCtx({ sessionContext: () => Effect.succeed([]) })
    ctx.ctx.storage = {
      get: (key: string) => Effect.sync(() => storage.get(key)),
      set: (key: string, value: unknown) => Effect.sync(() => { storage.set(key, value) }),
      remove: (key: string) => Effect.sync(() => { storage.delete(key) }),
    }
    const bridge = new SessionBridgeManager(ctx.ctx, DIR, undefined, {
      ...baseOptions,
      createProc: f.createProc,
      settlingPromptTimeoutMs: 30,
    })
    try {
      const lm = bridge.createLanguageModel("gemini-4-neon")
      const sid = "ses-revert-kill"
      const first = await lm.doStream({
        headers: { "x-opencode-session-id": sid },
        prompt: [user("turn one")],
      } as any)
      await readAllParts(first.stream)
      const session = (bridge as any).sessions.get(sid)
      expect(session.nativeSwarm).toBeUndefined()
      session.nativeSwarm = { acpSessionId: "acp-revert-0", workers: new Set(["w"]), unknownWorkersActive: false }
      expect(storage.get(`antigravity-acp:session:${sid}`)).toBe("acp-revert-0")

      await bridge.handleSessionRevert(sid)
      expect(f.procs[0].closeSessionConfirmedCalls).toEqual(["acp-revert-0"])
      expect(f.procs[0].isClosed).toBe(true)
      expect(f.procs[0].disposed).toBe(true)
      expect(session.proc).toBeUndefined()
      expect(session.acpSessionId).toBeUndefined()
      expect(session.pendingRevertFork).toBe(true)
      expect(session.pendingFreshHandoff).toBe(true)
      expect(session.revertGeneration).toBe(1)
      expect(typeof session.revertedAt).toBe("number")
      expect(session.nativeSwarm).toBeUndefined()
      expect(storage.has(`antigravity-acp:session:${sid}`)).toBe(false)

      // A late background tool result must not attach to a rolled-back turn.
      bridge.handleToolResult(
        sid,
        "old-call",
        { content: [{ type: "text", text: "<background-result>late</background-result>" }] },
        false,
      )
      expect(session.activeTurn).toBeUndefined()
      expect(session.pendingRevertFork).toBe(true)
    } finally {
      await bridge.disposeAll()
    }

    // Uninstalled/superseded proc exit must not clobber a live session.
    const f2 = makeProcFactory((opts, index) => ({
      sessionId: `acp-live-${index}`,
      onPrompt: async () => ({ stopReason: "end_turn" }),
    }))
    const bridge2 = new SessionBridgeManager(makeContext(), DIR, undefined, {
      ...baseOptions,
      createProc: f2.createProc,
    })
    try {
      const lm2 = bridge2.createLanguageModel("gemini-4-neon")
      const sid = "ses-live-exit-guard"
      await readAllParts((await lm2.doStream({
        headers: { "x-opencode-session-id": sid },
        prompt: [user("one")],
      } as any)).stream)
      const s = (bridge2 as any).sessions.get(sid)
      const stale = createFakeProc({ sessionId: "acp-stale" })
      ;(bridge2 as any).handleProcExit(s, stale, 1, null, "old proc crashed", false)
      expect(s.proc).toBe(f2.procs[0])
      expect(s.acpSessionId).toBe("acp-live-0")
      expect(s.lastError).toBeNull()
      await readAllParts((await lm2.doStream({
        headers: { "x-opencode-session-id": sid },
        prompt: [user("two")],
      } as any)).stream)
      expect(f2.procs).toHaveLength(1)
      expect(f2.procs[0].promptCalls).toHaveLength(2)
    } finally {
      await bridge2.disposeAll()
    }

    // Installed proc dying during an active turn arms fresh handoff and clears storage.
    const pendingPrompt = deferred<AcpPromptResult>()
    const f3 = makeProcFactory((opts, index) => ({
      sessionId: `acp-crash-${index}`,
      onPrompt: () => (index === 0 ? pendingPrompt.promise : { stopReason: "end_turn" }),
    }))
    const storage3 = new Map<string, unknown>()
    const ctx3 = createMockCtx({ sessionContext: () => Effect.succeed([]) })
    ctx3.ctx.storage = {
      get: (key: string) => Effect.sync(() => storage3.get(key)),
      set: (key: string, value: unknown) => Effect.sync(() => { storage3.set(key, value) }),
      remove: (key: string) => Effect.sync(() => { storage3.delete(key) }),
    }
    const bridge3 = new SessionBridgeManager(ctx3.ctx, DIR, undefined, {
      ...baseOptions,
      createProc: f3.createProc,
    })
    try {
      const lm3 = bridge3.createLanguageModel("gemini-4-neon")
      const sid = "ses-crash-active"
      const r1 = await lm3.doStream({
        headers: { "x-opencode-session-id": sid },
        prompt: [user("active")],
      } as any)
      const reading = readAllParts(r1.stream)
      await waitUntil(() => f3.procs[0]?.promptCalls.length === 1)
      const s3 = (bridge3 as any).sessions.get(sid)
      expect(storage3.get(`antigravity-acp:session:${sid}`)).toBe("acp-crash-0")
      f3.optionList[0].onExit?.(1, null, "segfault")
      const parts = await reading
      expect(parts.some((p) => p.type === "error")).toBe(true)
      expect(s3.pendingFreshHandoff).toBe(true)
      expect(s3.proc).toBeUndefined()
      await waitFor(() => !storage3.has(`antigravity-acp:session:${sid}`), 1000)
      const r2 = await lm3.doStream({
        headers: { "x-opencode-session-id": sid },
        prompt: [
          user("active"),
          { role: "assistant", content: [{ type: "text", text: "partial" }] },
          user("continue"),
        ],
      } as any)
      const parts2 = await readAllParts(r2.stream)
      expect(parts2.at(-1)?.finishReason?.unified).toBe("stop")
      expect(f3.procs).toHaveLength(2)
      const sent = JSON.stringify(f3.procs[1].promptCalls.at(-1)?.blocks ?? [])
      expect(sent).toContain(TEXT_ONLY_HANDOFF_HEADER)
    } finally {
      await bridge3.disposeAll()
    }
  })

  test.each(["timeout", "network"] as const)(
    "authenticate %s kills the hung proc and succeeds on the single respawn retry",
    async (kind) => {
      const f = makeProcFactory((_opts, index) => ({
        sessionId: `acp-auth-${index}`,
        onAuthenticate: () => {
          if (index > 0) return {}
          const err: any = kind === "timeout"
            ? Object.assign(new Error("authenticate timed out"), { acpTimeout: true })
            : Object.assign(new Error("connect ENOTFOUND"), { code: "ENOTFOUND" })
          throw err
        },
        onPrompt: async () => ({ stopReason: "end_turn" }),
      }))
      const bridge = new SessionBridgeManager(makeContext(), DIR, undefined, {
        ...baseOptions,
        createProc: f.createProc,
      })
      try {
        const lm = bridge.createLanguageModel("gemini-4-neon")
        const { stream } = await lm.doStream({
          headers: { "x-opencode-session-id": `ses-auth-${kind}` },
          prompt: [user("hello")],
        } as any)
        const parts = await readAllParts(stream)
        expect(parts.at(-1)?.finishReason?.unified).toBe("stop")
        expect(f.procs).toHaveLength(2)
        expect(f.procs[0].isClosed).toBe(true)
        expect(f.procs[0].disposed).toBe(true)
        expect(f.procs[1].promptCalls).toHaveLength(1)
      } finally {
        await bridge.disposeAll()
      }
    },
  )

  test.each([
    "RESOURCE_EXHAUSTED (code 429)",
    "5-hour usage limit reached (quota)",
    "PERMISSION_DENIED (code 403)",
  ])("authenticate does not retry on fast-stop error: %s", async (message) => {
    const f = makeProcFactory(() => ({
      sessionId: "acp-auth-no-retry",
      onAuthenticate: () => {
        throw new Error(message)
      },
    }))
    const bridge = new SessionBridgeManager(makeContext(), DIR, undefined, {
      ...baseOptions,
      createProc: f.createProc,
    })
    try {
      const lm = bridge.createLanguageModel("gemini-4-neon")
      await expect(lm.doStream({
        headers: { "x-opencode-session-id": "ses-auth-no-retry" },
        prompt: [user("hello")],
      } as any)).rejects.toThrow()
      expect(f.procs).toHaveLength(1)
      expect(f.procs[0].disposed).toBe(true)
    } finally {
      await bridge.disposeAll()
    }
  })

  test("authenticate retries at most once when the replacement also times out", async () => {
    const f = makeProcFactory((opts, index) => ({
      sessionId: `acp-auth-twice-${index}`,
      onAuthenticate: () => {
        throw Object.assign(new Error("authenticate timed out"), { acpTimeout: true })
      },
    }))
    const bridge = new SessionBridgeManager(makeContext(), DIR, undefined, {
      ...baseOptions,
      createProc: f.createProc,
    })
    try {
      const lm = bridge.createLanguageModel("gemini-4-neon")
      await expect(lm.doStream({
        headers: { "x-opencode-session-id": "ses-auth-twice" },
        prompt: [user("hello")],
      } as any)).rejects.toThrow(/timed out/)
      expect(f.procs).toHaveLength(2)
      expect(f.procs.every((p) => p.disposed)).toBe(true)
    } finally {
      await bridge.disposeAll()
    }
  })

  test("warmSpare is evicted on TTL expiry, sleep jump, and haltTurnOnApiError", async () => {
    // 1. TTL expiry rejects and disposes the spare, spawning fresh.
    const ttlFactory = makeProcFactory((opts, index) => ({
      sessionId: `acp-ttl-${index}`,
      onPrompt: async () => ({ stopReason: "end_turn" }),
    }))
    const ttlBridge = new SessionBridgeManager(makeContext(), DIR, undefined, {
      ...baseOptions,
      createProc: ttlFactory.createProc,
      warmSpareTtlMs: 1_000,
    })
    try {
      await ttlBridge.warmSession("")
      await waitUntil(() => Boolean((ttlBridge as any).warmSpare?.proc))
      const spare = (ttlBridge as any).warmSpare
      spare.createdAt -= 5_000
      const lm = ttlBridge.createLanguageModel("gemini-4-neon")
      await readAllParts((await lm.doStream({
        headers: { "x-opencode-session-id": "ses-ttl" },
        prompt: [user("hello")],
      } as any)).stream)
      expect(ttlFactory.procs).toHaveLength(2)
      expect(spare.proc.isClosed).toBe(true)
      expect((ttlBridge as any).warmSpare).toBeUndefined()
      expect(ttlBridge.getState("ses-ttl").connected).toBe(true)
    } finally {
      await ttlBridge.disposeAll()
    }

    // 2. Wall clock jumping ahead of monotonic time (> 15s) is treated as host sleep.
    const sleepFactory = makeProcFactory((opts, index) => ({
      sessionId: `acp-sleep-${index}`,
      onPrompt: async () => ({ stopReason: "end_turn" }),
    }))
    const sleepBridge = new SessionBridgeManager(makeContext(), DIR, undefined, {
      ...baseOptions,
      createProc: sleepFactory.createProc,
    })
    try {
      await sleepBridge.warmSession("")
      await waitUntil(() => Boolean((sleepBridge as any).warmSpare?.proc))
      const spare = (sleepBridge as any).warmSpare
      spare.createdAt -= 20_000
      const lm = sleepBridge.createLanguageModel("gemini-4-neon")
      await readAllParts((await lm.doStream({
        headers: { "x-opencode-session-id": "ses-sleep" },
        prompt: [user("hello")],
      } as any)).stream)
      expect(sleepFactory.procs).toHaveLength(2)
      expect(spare.proc.isClosed).toBe(true)
      expect(sleepBridge.getState("ses-sleep").connected).toBe(true)
    } finally {
      await sleepBridge.disposeAll()
    }

    // 3. haltTurnOnApiError evicts/disposes a warmed spare so stale-auth procs are not claimed.
    const pending = deferred<AcpPromptResult>()
    const apiFactory = makeProcFactory((opts, index) => ({
      sessionId: `acp-api-${index}`,
      onPrompt: () => (index === 0 ? pending.promise : { stopReason: "end_turn" }),
    }))
    const apiBridge = new SessionBridgeManager(makeContext(), DIR, undefined, {
      ...baseOptions,
      createProc: apiFactory.createProc,
    })
    try {
      const lm = apiBridge.createLanguageModel("gemini-4-neon")
      const sid = "ses-api-evict-spare"
      const { stream } = await lm.doStream({
        headers: { "x-opencode-session-id": sid },
        prompt: [user("work")],
      } as any)
      const reading = readAllParts(stream)
      await waitUntil(() => apiFactory.procs[0]?.promptCalls.length === 1)
      await apiBridge.warmSession("")
      await waitUntil(() => Boolean((apiBridge as any).warmSpare?.proc))
      const spareProc = (apiBridge as any).warmSpare.proc as FakeProc
      pending.reject(new Error("Third-party quota reached"))
      const parts = await reading
      expect(parts.at(-1)?.finishReason?.raw).toBe("quota_cooldown")
      await waitUntil(() => (apiBridge as any).warmSpare === undefined, 1000)
      expect(spareProc.isClosed).toBe(true)
      expect(apiFactory.procs).toHaveLength(2)
    } finally {
      await apiBridge.disposeAll()
    }
  })

  test("prompt inactivity watchdog fires on a silent hang and retires the proc", async () => {
    const f = makeProcFactory((opts, index) => ({
      sessionId: `acp-watchdog-${index}`,
      onPrompt: () => new Promise<AcpPromptResult>(() => {}),
    }))
    const storage = new Map<string, unknown>()
    const ctx = createMockCtx({ sessionContext: () => Effect.succeed([]) })
    ctx.ctx.storage = {
      get: (key: string) => Effect.sync(() => storage.get(key)),
      set: (key: string, value: unknown) => Effect.sync(() => { storage.set(key, value) }),
      remove: (key: string) => Effect.sync(() => { storage.delete(key) }),
    }
    const bridge = new SessionBridgeManager(ctx.ctx, DIR, undefined, {
      ...baseOptions,
      createProc: f.createProc,
      promptInactivityTimeoutMs: 80,
      watchdogSliceMs: 15,
    })
    try {
      const lm = bridge.createLanguageModel("gemini-4-neon")
      const sid = "ses-watchdog-hang"
      const { stream } = await lm.doStream({
        headers: { "x-opencode-session-id": sid },
        prompt: [user("silent hang")],
      } as any)
      const parts = await readAllParts(stream)
      const errPart = parts.find((p) => p.type === "error")
      expect(errPart).toBeDefined()
      expect(String(errPart?.error)).toMatch(/timed out/i)
      const session = (bridge as any).sessions.get(sid)
      expect(f.procs[0].cancelCalls).toEqual(["acp-watchdog-0"])
      expect(f.procs[0].isClosed).toBe(true)
      expect(session.proc).toBeUndefined()
      expect(session.acpSessionId).toBeUndefined()
      expect(session.pendingFreshHandoff).toBe(true)
      expect(session.activeTurn).toBeUndefined()
      expect(session.startGeneration).toBeGreaterThan(0)
      await waitFor(() => !storage.has(`antigravity-acp:session:${sid}`), 1000)
    } finally {
      await bridge.disposeAll()
    }
  })

  test("watchdog pauses for pending MCP calls, resets on ACP updates, and ignores host-sleep jumps", async () => {
    const f = makeProcFactory((opts, index) => ({
      sessionId: `acp-watchdog-manual-${index}`,
      onPrompt: () => new Promise<AcpPromptResult>(() => {}),
    }))
    const bridge = new SessionBridgeManager(makeContext(), DIR, undefined, {
      ...baseOptions,
      createProc: f.createProc,
      promptInactivityTimeoutMs: 1_500,
      watchdogSliceMs: 1_000,
    })
    try {
      const lm = bridge.createLanguageModel("gemini-4-neon")
      const sid = "ses-watchdog-manual"
      const { stream } = await lm.doStream({
        headers: { "x-opencode-session-id": sid },
        prompt: [user("silent")],
      } as any)
      const reading = readAllParts(stream)
      const s = (bridge as any).sessions.get(sid)
      await waitUntil(() => Boolean(s.activeTurn))
      const turn = s.activeTurn
      const tick = () => (bridge as any).promptWatchdogTick(s, turn)
      const normalTick = () => {
        turn.inactivityLastTickWall = Date.now() - 1_000
        tick()
      }
      const sleepJumpTick = () => {
        turn.inactivityLastTickWall = Date.now() - 1_000 - 20_000
        tick()
      }

      // One normal slice accumulates, but an ACP update resets silence to zero.
      normalTick()
      expect(turn.inactivitySilenceMs).toBe(1_000)
      expect(s.activeTurn).toBe(turn)
      ;(bridge as any).handleAcpUpdate(s, {
        sessionUpdate: "agent_thought_chunk",
        content: { type: "text", text: "still working" },
      })
      expect(turn.inactivitySilenceMs).toBe(0)
      normalTick()
      expect(turn.inactivitySilenceMs).toBe(1_000)
      expect(s.activeTurn).toBe(turn)

      // Host sleep (wall clock jumped > 10s beyond the slice) adds no silence.
      sleepJumpTick()
      expect(turn.inactivitySilenceMs).toBe(1_000)
      expect(s.activeTurn).toBe(turn)

      // Pending MCP calls pause and reset silence instead of tripping the timeout.
      turn.pendingMcpCalls.set("pending", {
        toolCallId: "pending",
        openCodeToolName: "execute",
        args: {},
        resolve: () => {},
      })
      normalTick()
      expect(turn.inactivitySilenceMs).toBe(0)
      normalTick()
      expect(turn.inactivitySilenceMs).toBe(0)
      expect(s.activeTurn).toBe(turn)
      turn.pendingMcpCalls.delete("pending")

      // Once nothing pauses it, two normal slices exceed the 1500ms timeout.
      normalTick()
      expect(turn.inactivitySilenceMs).toBe(1_000)
      expect(s.activeTurn).toBe(turn)
      normalTick()

      const parts = await reading
      const errPart = parts.find((p) => p.type === "error")
      expect(errPart).toBeDefined()
      expect(String(errPart?.error)).toMatch(/timed out/i)
      expect(f.procs[0].cancelCalls).toEqual(["acp-watchdog-manual-0"])
      expect(f.procs[0].isClosed).toBe(true)
    } finally {
      await bridge.disposeAll()
    }
  })
})
