import { expect, test } from "bun:test"
import fs from "node:fs"
import os from "node:os"
import path from "node:path"
import { AcpProcess, type AcpProcessOptions } from "../src/acp-client.js"
import { deferred } from "./_helpers/async.js"

const fakeAgy = String.raw`#!/usr/bin/env node
const fs = require("node:fs")
const readline = require("node:readline")
const scenario = process.env.FAKE_AGY_RELIABILITY_SCENARIO || "default"

function ready() {
  fs.writeFileSync("agy.pid", String(process.pid))
  process.stdout.write(JSON.stringify({
    jsonrpc: "2.0",
    method: "session/update",
    params: { sessionId: "fake", update: { sessionUpdate: "ready", pid: process.pid } },
  }) + "\n")
}

if (scenario === "ignore-term") {
  process.on("SIGTERM", () => {})
  ready()
  setInterval(() => {}, 60000)
} else if (scenario === "stdout-dies") {
  const rl = readline.createInterface({ input: process.stdin })
  rl.on("line", (line) => {
    if (!line.trim()) return
    const msg = JSON.parse(line)
    if (msg.method === "session/prompt") {
      process.stdout.end()
      return
    }
    if (msg.id !== undefined) {
      process.stdout.write(JSON.stringify({ jsonrpc: "2.0", id: msg.id, result: {} }) + "\n")
    }
  })
  ready()
  setInterval(() => {}, 60000)
} else if (scenario === "hang-rpcs") {
  const rl = readline.createInterface({ input: process.stdin })
  rl.on("line", () => {})
  ready()
  setInterval(() => {}, 60000)
} else if (scenario === "close-session") {
  const rl = readline.createInterface({ input: process.stdin })
  rl.on("line", (line) => {
    if (!line.trim()) return
    const msg = JSON.parse(line)
    if (msg.method !== "session/close") return
    const sid = msg.params && msg.params.sessionId
    if (sid === "ok") {
      process.stdout.write(JSON.stringify({ jsonrpc: "2.0", id: msg.id, result: {} }) + "\n")
    } else if (sid === "err") {
      process.stdout.write(JSON.stringify({
        jsonrpc: "2.0",
        id: msg.id,
        error: { code: -32000, message: "close failed" },
      }) + "\n")
    }
  })
  ready()
  setInterval(() => {}, 60000)
} else {
  ready()
  setInterval(() => {}, 60000)
}
`

function setup() {
  const cwd = fs.mkdtempSync(path.join(os.tmpdir(), "acp-client-reliability-"))
  const scriptPath = path.join(cwd, "fake-agy.cjs")
  fs.writeFileSync(scriptPath, fakeAgy, { mode: 0o755 })
  return {
    cwd,
    scriptPath,
    cleanup: () => fs.rmSync(cwd, { recursive: true, force: true }),
  }
}

function createProc(
  scenario: string,
  options: Omit<AcpProcessOptions, "onUpdate"> & {
    onUpdate?: (sessionId: string, update: any) => void
  },
): { proc: AcpProcess; ready: Promise<number> } {
  const ready = deferred<number>()
  const prev = process.env.FAKE_AGY_RELIABILITY_SCENARIO
  process.env.FAKE_AGY_RELIABILITY_SCENARIO = scenario
  let proc: AcpProcess
  try {
    proc = new AcpProcess({
      ...options,
      onUpdate: (sessionId, update) => {
        if ((update as any).sessionUpdate === "ready") ready.resolve(Number((update as any).pid))
        options.onUpdate?.(sessionId, update)
      },
    })
  } finally {
    if (prev === undefined) delete process.env.FAKE_AGY_RELIABILITY_SCENARIO
    else process.env.FAKE_AGY_RELIABILITY_SCENARIO = prev
  }
  return { proc, ready: ready.promise }
}

function withTimeout<T>(promise: Promise<T>, timeoutMs: number, message: string): Promise<T> {
  return Promise.race([
    promise,
    new Promise<never>((_, reject) => {
      const timer = setTimeout(() => reject(new Error(message)), timeoutMs)
      timer.unref?.()
    }),
  ])
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms))
}

function killGroup(pid: number): void {
  try {
    process.kill(-pid, "SIGKILL")
  } catch {
    try {
      process.kill(pid, "SIGKILL")
    } catch {}
  }
}

test.skipIf(process.platform === "win32")(
  "stdout close fails a pending prompt promptly while the child stays alive",
  async () => {
    const { cwd, scriptPath, cleanup } = setup()
    let proc: AcpProcess | undefined
    let pid: number | undefined
    try {
      const created = createProc("stdout-dies", { cwd, binaryPath: scriptPath })
      proc = created.proc
      pid = await withTimeout(created.ready, 2_000, "fake agy did not start")
      const started = Date.now()
      await expect(
        proc.prompt("ses-1", [{ type: "text", text: "hi" }]),
      ).rejects.toThrow(/stdout/i)
      expect(Date.now() - started).toBeLessThan(1_000)
      expect(proc.isClosed).toBe(true)
      expect(() => process.kill(pid!, 0)).not.toThrow()
    } finally {
      if (proc) await withTimeout(proc.dispose(), 2_000, "dispose timed out")
      if (pid) killGroup(pid)
      cleanup()
    }
  },
)

test("spawn ENOENT and non-ENOENT errors invoke onExit exactly once", async () => {
  const cwd = fs.mkdtempSync(path.join(os.tmpdir(), "acp-client-spawn-error-"))
  try {
    const cases: Array<{ label: string; binaryPath: string }> = [
      { label: "enoent", binaryPath: path.join(cwd, "missing-agy") },
    ]
    if (process.platform !== "win32") {
      const nonExecutable = path.join(cwd, "not-executable")
      fs.writeFileSync(nonExecutable, "#!/bin/sh\nexit 0\n", { mode: 0o644 })
      cases.push({ label: "non-enoent", binaryPath: nonExecutable })
    }

    for (const { label, binaryPath } of cases) {
      const exits: Array<{ code: number | null; signal: NodeJS.Signals | null; tail: string }> = []
      const firstExit = deferred<void>()
      let proc: AcpProcess | undefined
      try {
        proc = new AcpProcess({
          cwd,
          binaryPath,
          onExit: (code, signal, tail) => {
            exits.push({ code, signal, tail })
            firstExit.resolve()
          },
        })
        await withTimeout(firstExit.promise, 2_000, `onExit not called for ${label}`)
        await sleep(50)
        expect(exits.length).toBe(1)
        expect(exits[0]?.code).toBeNull()
        expect(exits[0]?.signal).toBeNull()
      } finally {
        await proc?.dispose()
      }
    }
  } finally {
    fs.rmSync(cwd, { recursive: true, force: true })
  }
})

test.skipIf(process.platform === "win32")(
  "killImmediate shortens an in-flight dispose/stop",
  async () => {
    const { cwd, scriptPath, cleanup } = setup()
    let proc: AcpProcess | undefined
    let pid: number | undefined
    try {
      const exitSignal = deferred<NodeJS.Signals | null>()
      const created = createProc("ignore-term", {
        cwd,
        binaryPath: scriptPath,
        onExit: (_code, signal) => exitSignal.resolve(signal),
      })
      proc = created.proc
      pid = await withTimeout(created.ready, 2_000, "fake agy did not start")
      const disposal = proc.dispose()
      await sleep(50)
      const escalatedAt = Date.now()
      proc.killImmediate()
      await withTimeout(disposal, 2_000, "dispose did not resolve after killImmediate")
      expect(Date.now() - escalatedAt).toBeLessThan(1_000)
      expect(await withTimeout(exitSignal.promise, 2_000, "missing exit signal")).toBe("SIGKILL")
      expect(() => process.kill(pid!, 0)).toThrow()
    } finally {
      if (pid) killGroup(pid)
      cleanup()
    }
  },
)

test.skipIf(process.platform === "win32")(
  "stop resolves at the hard deadline even when exit/close never emit",
  async () => {
    const { cwd, scriptPath, cleanup } = setup()
    let proc: AcpProcess | undefined
    let pid: number | undefined
    try {
      const created = createProc("ignore-term", { cwd, binaryPath: scriptPath })
      proc = created.proc
      pid = await withTimeout(created.ready, 2_000, "fake agy did not start")
      const signals: string[] = []
      ;(proc as any).signalProcess = (sig: string) => {
        signals.push(sig)
      }
      const started = Date.now()
      await withTimeout(
        (proc as any).stop("hard deadline test", 20, false),
        2_500,
        "stop did not resolve via hard deadline",
      )
      const elapsed = Date.now() - started
      expect(signals).toEqual(["SIGTERM", "SIGKILL"])
      expect(elapsed).toBeGreaterThanOrEqual(450)
      expect(elapsed).toBeLessThan(1_500)
      expect(() => process.kill(pid!, 0)).not.toThrow()
    } finally {
      if (pid) killGroup(pid)
      cleanup()
    }
  },
)

test.skipIf(process.platform === "win32")(
  "AbortSignal aborts initialize() and authenticate() promptly",
  async () => {
    const { cwd, scriptPath, cleanup } = setup()
    const prevAuthMethod = process.env.ANTIGRAVITY_ACP_AUTH_METHOD
    let proc: AcpProcess | undefined
    let pid: number | undefined
    process.env.ANTIGRAVITY_ACP_AUTH_METHOD = "oauth-personal"
    try {
      const created = createProc("hang-rpcs", { cwd, binaryPath: scriptPath })
      proc = created.proc
      pid = await withTimeout(created.ready, 2_000, "fake agy did not start")

      const initController = new AbortController()
      const initReason = new Error("initialize aborted by test")
      setTimeout(() => initController.abort(initReason), 40)
      const initStarted = Date.now()
      await expect(proc.initialize({ signal: initController.signal })).rejects.toThrow(
        "initialize aborted by test",
      )
      expect(Date.now() - initStarted).toBeLessThan(1_000)

      const authController = new AbortController()
      const authReason = new Error("authenticate aborted by test")
      setTimeout(() => authController.abort(authReason), 40)
      const authStarted = Date.now()
      await expect(proc.authenticate({ signal: authController.signal })).rejects.toThrow(
        "authenticate aborted by test",
      )
      expect(Date.now() - authStarted).toBeLessThan(1_000)
    } finally {
      if (prevAuthMethod === undefined) delete process.env.ANTIGRAVITY_ACP_AUTH_METHOD
      else process.env.ANTIGRAVITY_ACP_AUTH_METHOD = prevAuthMethod
      if (proc) await withTimeout(proc.dispose(), 2_000, "dispose timed out")
      if (pid) killGroup(pid)
      cleanup()
    }
  },
)

test.skipIf(process.platform === "win32")(
  "closeSessionConfirmed reports success, errors, and timeouts; closeSession stays compatible",
  async () => {
    const { cwd, scriptPath, cleanup } = setup()
    let proc: AcpProcess | undefined
    let pid: number | undefined
    try {
      const created = createProc("close-session", { cwd, binaryPath: scriptPath })
      proc = created.proc
      pid = await withTimeout(created.ready, 2_000, "fake agy did not start")
      expect(await proc.closeSessionConfirmed("ok", { timeoutMs: 500 })).toBe(true)
      expect(await proc.closeSessionConfirmed("err", { timeoutMs: 500 })).toBe(false)
      const started = Date.now()
      expect(await proc.closeSessionConfirmed("timeout", { timeoutMs: 50 })).toBe(false)
      expect(Date.now() - started).toBeLessThan(1_000)
      expect(await proc.closeSession("timeout", { timeoutMs: 50 })).toBeUndefined()
    } finally {
      if (proc) await withTimeout(proc.dispose(), 2_000, "dispose timed out")
      if (pid) killGroup(pid)
      cleanup()
    }
  },
)
