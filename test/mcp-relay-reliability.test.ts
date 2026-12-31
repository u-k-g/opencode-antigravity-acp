import { expect, test } from "bun:test"
import fs from "node:fs"
import path from "node:path"
import {
  clearAgyMcpDiscoveryCache,
  buildMcpServersForSession,
  proxyScopeKeyForCwd,
  resolveEffectivePassthroughMcps,
  type BridgeMcpPassthroughHost,
  type ResolvedPassthroughMcps,
} from "../src/bridge-mcp-passthrough.js"
import { McpRelayServer, proxyTargetKey } from "../src/mcp-relay.js"
import { createMockCtx } from "./_helpers/mock-ctx.js"
import { makeTempDir, startTestServer, writeJson } from "./_helpers/temp.js"

function authHeaders(relay: McpRelayServer): Record<string, string> {
  return Object.fromEntries(relay.authHeaders().map((h) => [h.name, h.value]))
}

async function withTimeout<T>(promise: Promise<T>, ms: number, label: string): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined
  try {
    return await Promise.race([
      promise,
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error(`timed out waiting for ${label}`)), ms)
      }),
    ])
  } finally {
    if (timer) clearTimeout(timer)
  }
}

function makeMinimalHost(
  relay: McpRelayServer,
  options: {
    readonly defaultCwd: string
    readonly sessions?: Map<string, any>
    readonly configs?: Map<string, any>
    readonly mode?: "off" | "manual" | "dedup" | "all"
    readonly discoverAgyMcpsOverride?: (cwd: string) => readonly any[]
    readonly agyMcpDiscoveryCacheTtlMs?: number
  },
): BridgeMcpPassthroughHost {
  const { ctx } = createMockCtx()
  const configs = options.configs ?? new Map<string, any>()
  const sessions = options.sessions ?? new Map<string, any>()
  const passthroughNames = new Set<string>()
  return {
    ctx,
    defaultCwd: options.defaultCwd,
    mcpRelay: relay,
    sessions,
    getAvailableMcpConfigs: () => configs,
    ...(options.discoverAgyMcpsOverride
      ? { discoverAgyMcpsOverride: options.discoverAgyMcpsOverride }
      : {}),
    ...(options.agyMcpDiscoveryCacheTtlMs !== undefined
      ? { agyMcpDiscoveryCacheTtlMs: options.agyMcpDiscoveryCacheTtlMs }
      : {}),
    getMcpPassthroughMode: () => options.mode ?? "all",
    setMcpPassthroughModeValue: () => {},
    getPassthroughMcpNames: () => passthroughNames,
    replacePassthroughMcpNames: () => {},
    getPassthroughLoadPromise: () => null,
    setPassthroughLoadPromise: () => {},
  }
}

test("bounds slow upstream tools/list fetch and streaming body reads while allowing slower tools/call responses", async () => {
  const upstream = await startTestServer((req, res) => {
    const pathname = new URL(req.url ?? "/", "http://127.0.0.1").pathname
    req.resume()
    if (pathname === "/hang-body") {
      res.writeHead(200, { "content-type": "application/json" })
      res.write('{"jsonrpc":"2.0","id":1,"result":')
      return
    }
    if (pathname === "/hang-headers") {
      return
    }
    if (pathname === "/slow-call") {
      setTimeout(() => {
        res.writeHead(200, { "content-type": "application/json" })
        res.end(JSON.stringify({ jsonrpc: "2.0", id: 2, result: { ok: true } }))
      }, 260)
      return
    }
    if (pathname === "/hang-init") {
      res.writeHead(200, { "content-type": "text/event-stream" })
      res.write('data: {"jsonrpc":"2.0","id":1,"result":{}}\n\n')
      return
    }
    res.writeHead(404, { "content-type": "application/json" })
    res.end("{}")
  })
  const relay = new McpRelayServer({
    getTools: () => [],
    callTool: async () => ({ content: [] }),
    proxyPreloadTimeoutMs: 120,
    proxyToolCallTimeoutMs: 700,
  })
  try {
    await relay.start()
    const auth = authHeaders(relay)
    const post = (url: string, method: string, id: number) =>
      fetch(url, {
        method: "POST",
        headers: { ...auth, "content-type": "application/json" },
        body: JSON.stringify({ jsonrpc: "2.0", id, method, params: {} }),
      })

    const hangBody = relay.registerHttpProxy("hang-body", { url: `${upstream.url}/hang-body` })!
    const startedBody = Date.now()
    const bodyRes = await withTimeout(
      post(hangBody, "tools/list", 1),
      2_000,
      "tools/list body timeout response",
    )
    expect(Date.now() - startedBody).toBeLessThan(1_500)
    expect(bodyRes.status).toBe(502)
    expect(await bodyRes.json()).toMatchObject({
      jsonrpc: "2.0",
      id: 1,
      error: { code: -32603 },
    })

    const hangHeaders = relay.registerHttpProxy("hang-headers", { url: `${upstream.url}/hang-headers` })!
    const startedHeaders = Date.now()
    const headersRes = await withTimeout(
      post(hangHeaders, "tools/list", 2),
      2_000,
      "tools/list header timeout response",
    )
    expect(Date.now() - startedHeaders).toBeLessThan(1_500)
    expect(headersRes.status).toBe(502)

    const hangInit = relay.registerHttpProxy("hang-init", { url: `${upstream.url}/hang-init` })!
    const startedInit = Date.now()
    const initRes = await withTimeout(post(hangInit, "initialize", 3), 2_000, "initialize response")
    expect(await withTimeout(initRes.text(), 2_000, "initialize body completion")).toContain("jsonrpc")
    expect(Date.now() - startedInit).toBeLessThan(1_500)

    const slowCall = relay.registerHttpProxy("slow-call", { url: `${upstream.url}/slow-call` })!
    const callRes = await post(slowCall, "tools/call", 4)
    expect(callRes.status).toBe(200)
    expect(await callRes.json()).toEqual({
      jsonrpc: "2.0",
      id: 2,
      result: { ok: true },
    })
  } finally {
    await relay.stop()
    await upstream.close()
  }
}, 10_000)

test("invalid upstream proxy URLs are rejected and skipped when building ACP MCP servers", async () => {
  const { ctx } = createMockCtx()
  const relay = new McpRelayServer({
    getTools: () => [],
    callTool: async () => ({ content: [] }),
  })
  await relay.start()
  try {
    expect(relay.registerHttpProxy("bad", { url: "file:///etc/hosts" })).toBeUndefined()
    expect(relay.getHttpProxyTarget("bad")).toBeUndefined()

    const cwd = "/tmp/acp-relay-invalid-url"
    const host = makeMinimalHost(relay, {
      defaultCwd: cwd,
      configs: new Map([["shared", { type: "remote", url: "https://example.test/mcp" }]]),
      discoverAgyMcpsOverride: () => [],
    })
    const resolved: ResolvedPassthroughMcps = {
      mode: "manual",
      agyServers: [],
      entries: [],
      activeAcpServers: [
        { type: "http", name: "bad", url: "file:///etc/hosts" },
        { type: "http", name: "shared", url: "https://example.test/mcp" },
      ],
      effectiveNames: ["bad", "shared"],
      duplicateServerNames: new Set<string>(),
    }
    const { mcpServers } = buildMcpServersForSession(
      host,
      cwd,
      {} as any,
      "",
      resolved,
    )
    expect(mcpServers.map((s) => s.name)).toEqual(["shared"])
    expect(relay.getHttpProxyTarget("bad")).toBeUndefined()
  } finally {
    await relay.stop()
    expect(ctx).toBeDefined()
  }
})

test("scoped proxy targets keep same-named MCP servers in different cwds independent", async () => {
  const upstream = await startTestServer((req, res) => {
    req.resume()
    res.writeHead(200, { "content-type": "application/json" })
    res.end(JSON.stringify({ ok: true, path: req.url }))
  })
  const relay = new McpRelayServer({
    getTools: () => [],
    callTool: async () => ({ content: [] }),
  })
  try {
    await relay.start()
    const auth = authHeaders(relay)
    const proxyA = relay.registerHttpProxy("shared", { url: `${upstream.url}/scope-a` }, "scope-a")!
    const proxyB = relay.registerHttpProxy("shared", { url: `${upstream.url}/scope-b` }, "scope-b")!
    expect(proxyA).not.toBe(proxyB)
    expect(proxyA).toContain("/proxy/scope-a/shared")
    expect(proxyB).toContain("/proxy/scope-b/shared")
    expect(await (await fetch(proxyA, { headers: auth })).json()).toEqual({
      ok: true,
      path: "/scope-a",
    })
    expect(await (await fetch(proxyB, { headers: auth })).json()).toEqual({
      ok: true,
      path: "/scope-b",
    })

    relay.syncHttpProxies(new Set([
      proxyTargetKey("shared", "scope-a"),
      proxyTargetKey("shared", "scope-b"),
    ]))
    expect(relay.getHttpProxyTarget("shared", "scope-a")).toEqual({ url: `${upstream.url}/scope-a` })
    expect(relay.getHttpProxyTarget("shared", "scope-b")).toEqual({ url: `${upstream.url}/scope-b` })

    relay.syncHttpProxies(new Set([proxyTargetKey("shared", "scope-a")]))
    expect(relay.getHttpProxyTarget("shared", "scope-a")).toBeDefined()
    expect(relay.getHttpProxyTarget("shared", "scope-b")).toBeUndefined()
    expect((await fetch(proxyB, { headers: auth })).status).toBe(404)
    expect((await fetch(proxyA, { headers: auth })).status).toBe(200)

    // Bridge session launch registers cwd-scoped keys and sync keeps both cwds.
    const dirA = "/tmp/acp-relay-scope-a"
    const dirB = "/tmp/acp-relay-scope-b"
    const sessions = new Map<string, any>([
      ["ses-a", { cwd: dirA }],
      ["ses-b", { cwd: dirB }],
    ])
    const host = makeMinimalHost(relay, {
      defaultCwd: dirA,
      sessions,
      configs: new Map([["shared", { type: "remote", url: `${upstream.url}/mcp` }]]),
      mode: "all",
      discoverAgyMcpsOverride: () => [],
    })
    const resolvedA = resolveEffectivePassthroughMcps(host, dirA)
    const resolvedB = resolveEffectivePassthroughMcps(host, dirB)
    const builtA = buildMcpServersForSession(host, dirA, {} as any, "", resolvedA)
    const builtB = buildMcpServersForSession(host, dirB, {} as any, "", resolvedB)
    const urlA = builtA.mcpServers.find((s) => s.name === "shared")
    const urlB = builtB.mcpServers.find((s) => s.name === "shared")
    expect(urlA && "url" in urlA ? urlA.url : "").toContain(
      `/proxy/${proxyScopeKeyForCwd(dirA)}/shared`,
    )
    expect(urlB && "url" in urlB ? urlB.url : "").toContain(
      `/proxy/${proxyScopeKeyForCwd(dirB)}/shared`,
    )
    expect(urlA && "url" in urlA ? urlA.url : "").not.toBe(
      urlB && "url" in urlB ? urlB.url : "",
    )
    expect(relay.getHttpProxyTarget("shared", proxyScopeKeyForCwd(dirA))).toBeDefined()
    expect(relay.getHttpProxyTarget("shared", proxyScopeKeyForCwd(dirB))).toBeDefined()
  } finally {
    await relay.stop()
    await upstream.close()
  }
})

test("a closed relay listener resets state so start() rebinds on a fresh server", async () => {
  const relay = new McpRelayServer({
    getTools: () => [],
    callTool: async () => ({ content: [] }),
  })
  try {
    await relay.start()
    const firstServer = relay["server"]!
    const firstPort = relay["port"]
    expect(relay.isStarted()).toBe(true)
    expect(firstPort).toBeGreaterThan(0)

    await new Promise<void>((resolve) => {
      firstServer.close(() => resolve())
    })
    expect(relay.isStarted()).toBe(false)
    expect(relay["port"]).toBe(0)
    expect(relay["server"]).toBeUndefined()

    await relay.start()
    expect(relay.isStarted()).toBe(true)
    expect(relay["server"]).not.toBe(firstServer)
    const url = relay.urlForSession("after-rebind")
    const res = await fetch(url, {
      method: "POST",
      headers: { ...authHeaders(relay), "content-type": "application/json" },
      body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "ping" }),
    })
    expect(res.status).toBe(200)
    expect(await res.json()).toEqual({ jsonrpc: "2.0", id: 1, result: {} })
  } finally {
    await relay.stop()
  }
})

test("caches agy MCP discovery per cwd without repeated disk reads, while overrides stay live", async () => {
  const previousHome = process.env.HOME
  const tempHome = makeTempDir("acp-cache-home-")
  const cwd = makeTempDir("acp-cache-cwd-")
  const configPath = path.join(cwd, ".agents", "mcp_config.json")
  try {
    process.env.HOME = tempHome
    writeJson(configPath, {
      mcpServers: {
        "cached-srv": { command: "cached-command" },
      },
    })
    clearAgyMcpDiscoveryCache()
    const host = makeMinimalHost(new McpRelayServer({
      getTools: () => [],
      callTool: async () => ({ content: [] }),
    }), {
      defaultCwd: cwd,
      configs: new Map(),
      mode: "manual",
      agyMcpDiscoveryCacheTtlMs: 5_000,
    })

    const first = resolveEffectivePassthroughMcps(host, cwd)
    expect(first.agyServers.map((s) => s.name)).toEqual(["cached-srv"])

    // Deleting the file would change discovery fingerprints if disk were read
    // again; the TTL cache must return the previous result without touching disk.
    fs.rmSync(path.join(cwd, ".agents"), { recursive: true, force: true })
    const cached = resolveEffectivePassthroughMcps(host, cwd)
    expect(cached.agyServers.map((s) => s.name)).toEqual(["cached-srv"])

    clearAgyMcpDiscoveryCache(cwd)
    const refreshed = resolveEffectivePassthroughMcps(host, cwd)
    expect(refreshed.agyServers).toEqual([])

    // Test-injected discovery overrides are never cached.
    let active: readonly any[] = [
      {
        name: "override-a",
        normalizedName: "override-a",
        transport: "stdio",
        source: "workspace",
        sourcePath: "/mock/a.json",
      },
    ]
    const overrideHost = makeMinimalHost(host.mcpRelay, {
      defaultCwd: cwd,
      configs: new Map(),
      mode: "manual",
      discoverAgyMcpsOverride: () => active,
    })
    expect(resolveEffectivePassthroughMcps(overrideHost, cwd).agyServers.map((s) => s.name)).toEqual([
      "override-a",
    ])
    active = [
      {
        name: "override-b",
        normalizedName: "override-b",
        transport: "stdio",
        source: "workspace",
        sourcePath: "/mock/b.json",
      },
    ]
    expect(resolveEffectivePassthroughMcps(overrideHost, cwd).agyServers.map((s) => s.name)).toEqual([
      "override-b",
    ])
  } finally {
    clearAgyMcpDiscoveryCache()
    if (previousHome === undefined) delete process.env.HOME
    else process.env.HOME = previousHome
    fs.rmSync(tempHome, { recursive: true, force: true })
    fs.rmSync(cwd, { recursive: true, force: true })
  }
})
