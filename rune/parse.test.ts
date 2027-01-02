import { describe, expect, test } from "bun:test"
import { readFileSync } from "node:fs"
import { join } from "node:path"
import { Script } from "node:vm"

const parse = require("./parse.js")
const {
  boxSizeOf,
  claimInlineSummary,
  deviceToMachine,
  formatDuration,
  isNotFoundResponse,
  normalizeClaims,
  normalizePairedMachines,
  parseDevicePlatform,
  shortSessionId,
  summarizeFleet,
} = parse

const GIB = 1024 * 1024 * 1024

describe("boxSizeOf", () => {
  test("an explicit size wins", () => {
    expect(boxSizeOf({ size: "large", cores: 2 })).toBe("large")
    expect(boxSizeOf({ size: "small", cores: 32, ramBytes: 64 * GIB })).toBe("small")
  })

  test("derives from eight cores and 12 GiB", () => {
    expect(boxSizeOf({ cores: 4, ramBytes: 8 * GIB })).toBe("small")
    expect(boxSizeOf({ cores: 4, ramBytes: 16 * GIB })).toBe("small")
    expect(boxSizeOf({ cores: 8, ramBytes: 16 * GIB })).toBe("large")
  })

  test("reads every RAM shape", () => {
    expect(boxSizeOf({ cores: 8, latest: { mem_total: 16 * GIB } })).toBe("large")
    expect(boxSizeOf({ cores: 8, latest: { memTotal: 16 * GIB } })).toBe("large")
    expect(boxSizeOf({ cores: 8, ram_bytes: 16 * GIB })).toBe("large")
  })

  test("unprobed boxes are small", () => {
    expect(boxSizeOf({ cores: 8 })).toBe("small")
    expect(boxSizeOf({})).toBe("small")
  })
})

describe("formatDuration", () => {
  test("picks the compact unit", () => {
    expect(formatDuration(42)).toBe("42s")
    expect(formatDuration(60)).toBe("1m")
    expect(formatDuration(3599)).toBe("59m")
    expect(formatDuration(3600)).toBe("1h")
    expect(formatDuration(3660)).toBe("1h 1m")
    expect(formatDuration(86400)).toBe("1d")
    expect(formatDuration(90000)).toBe("1d 1h")
  })

  test("invalid input is a dash", () => {
    expect(formatDuration(null)).toBe("\u2014")
    expect(formatDuration(undefined)).toBe("\u2014")
    expect(formatDuration(NaN)).toBe("\u2014")
    expect(formatDuration("nope")).toBe("\u2014")
  })
})

describe("shortSessionId", () => {
  test("keeps short ids and clips long ones", () => {
    expect(shortSessionId("ses_abc")).toBe("ses_abc")
    expect(shortSessionId("ses_abcdefghijklmnop")).toBe("ses_abcdef\u2026")
    expect(shortSessionId("")).toBe("")
    expect(shortSessionId(null)).toBe("")
  })
})

const NOW = 1_700_000_000_000

describe("normalizeClaims", () => {
  test("prefers claims over active tasks", () => {
    const claims = normalizeClaims(
      {
        claims: [
          {
            task_id: "t1",
            title: "Fix the build",
            kind: "fuzz",
            mode: "shared",
            status: "running",
            owner_session: "ses_owner",
            owner_session_title: "Alice",
            claimed_sec: 120,
            idle_sec: 30,
            hung: true,
            hung_reason: "no output",
            is_long: true,
          },
        ],
        active_tasks: [{ id: "t2", title: "other", created_at_ms: NOW - 5_000 }],
      },
      NOW,
    )
    expect(claims).toHaveLength(1)
    expect(claims[0]).toMatchObject({
      taskId: "t1",
      title: "Fix the build",
      kind: "fuzz",
      mode: "shared",
      status: "running",
      ownerSession: "ses_owner",
      ownerTitle: "Alice",
      ownerLabel: "Alice",
      claimedSec: 120,
      idleSec: 30,
      hung: true,
      hungReason: "no output",
      isLong: true,
    })
  })

  test("fills a missing created_at_ms from the matching active task", () => {
    const claims = normalizeClaims(
      {
        claims: [{ task_id: "t1", title: "do work", mode: "exclusive", owner_session: "ses_x" }],
        active_tasks: [
          { id: "t1", title: "do work", created_at_ms: NOW - 90_000, heartbeat_at_ms: NOW - 5_000 },
        ],
      },
      NOW,
    )
    expect(claims[0].claimedSec).toBe(90)
    expect(claims[0].idleSec).toBe(5)
  })

  test("falls back to active tasks alone", () => {
    const claims = normalizeClaims(
      {
        active_tasks: [
          {
            id: "t7",
            title: "",
            mode: "exclusive",
            status: "running",
            owner_session: "ses_abcdefghijklmnop",
            created_at_ms: NOW - 10_000,
            heartbeat_at_ms: NOW - 2_000,
            hung_since_ms: NOW - 1_000,
            hung_reason: "quiet",
          },
        ],
      },
      NOW,
    )
    expect(claims).toHaveLength(1)
    expect(claims[0]).toMatchObject({
      taskId: "t7",
      title: "t7",
      ownerSession: "ses_abcdefghijklmnop",
      ownerTitle: null,
      ownerLabel: "ses_abcdef\u2026",
      claimedSec: 10,
      idleSec: 2,
      hung: true,
      hungReason: "quiet",
    })
  })

  test("an empty box has no claims", () => {
    expect(normalizeClaims({}, NOW)).toEqual([])
    expect(normalizeClaims(null, NOW)).toEqual([])
  })
})

describe("summarizeFleet", () => {
  const rows = [
    { isMaster: true, status: "online", state: "active", claims: [] },
    { isMaster: false, status: "online", state: "active", needsClean: false, claims: [] },
    {
      isMaster: false,
      status: "online",
      state: "active",
      needsClean: false,
      claims: [{ taskId: "a" }, { taskId: "b" }],
    },
    { isMaster: false, status: "offline", state: "active", needsClean: false, claims: [] },
  ]

  test("prefers the server's free_workers_by_size and wait queue", () => {
    const summary = summarizeFleet(rows, {
      freeBySize: { small: 3, large: 2 },
      waitQueueLen: 4,
      pollStalled: true,
      pollStallReason: "last poll 60s ago",
    })
    expect(summary.freeSmall).toBe(3)
    expect(summary.freeLarge).toBe(2)
    expect(summary.claimedCount).toBe(1)
    expect(summary.claimTotal).toBe(2)
    expect(summary.waitQueueLen).toBe(4)
    expect(summary.workerCount).toBe(3)
    expect(summary.pollStalled).toBe(true)
    expect(summary.pollStallReason).toBe("last poll 60s ago")
  })

  test("falls back to counting idle online workers", () => {
    const fallbackRows = [
      { isMaster: true, status: "online", state: "active", claims: [] },
      { isMaster: false, status: "online", state: "active", needsClean: false, claims: [], size: "small" },
      { isMaster: false, status: "online", state: "active", needsClean: false, claims: [], size: "large" },
      { isMaster: false, status: "online", state: "active", needsClean: false, claims: [], size: "large" },
      { isMaster: false, status: "online", state: "active", needsClean: true, claims: [], size: "large" },
      { isMaster: false, status: "offline", state: "active", needsClean: false, claims: [], size: "large" },
    ]
    const summary = summarizeFleet(fallbackRows, {})
    expect(summary.freeSmall).toBe(1)
    expect(summary.freeLarge).toBe(2)
    expect(summary.claimedCount).toBe(0)
    expect(summary.waitQueueLen).toBe(0)
    expect(summary.pollStalled).toBe(false)
  })

  test("tolerates missing meta", () => {
    const summary = summarizeFleet(undefined, undefined)
    expect(summary).toMatchObject({ freeSmall: 0, freeLarge: 0, claimedCount: 0, waitQueueLen: 0 })
  })
})

describe("claimInlineSummary", () => {
  const base = {
    taskId: "t1",
    title: "Fix the build",
    mode: "exclusive",
    ownerLabel: "Alice",
    claimedSec: 120,
    idleSec: 10,
    hung: false,
  }

  test("compact claim line", () => {
    expect(claimInlineSummary(base)).toBe("Fix the build \u00b7 Alice \u00b7 exclusive \u00b7 claimed 2m (idle 10s)")
  })

  test("includes the task kind", () => {
    expect(claimInlineSummary({ ...base, kind: "fuzz" })).toBe(
      "Fix the build \u00b7 Alice \u00b7 exclusive \u00b7 fuzz \u00b7 claimed 2m (idle 10s)",
    )
  })

  test("flags a hung claim", () => {
    expect(claimInlineSummary({ ...base, hung: true })).toBe(
      "Fix the build \u00b7 Alice \u00b7 exclusive \u00b7 claimed 2m (idle 10s) \u00b7 HUNG",
    )
  })
})

describe("device and legacy machine helpers", () => {
  test("parseDevicePlatform handles os/arch, OS-only, and ignores malformed strings", () => {
    expect(parseDevicePlatform("linux/x64")).toEqual({ os: "linux", arch: "x64" })
    expect(parseDevicePlatform("darwin/arm64")).toEqual({ os: "darwin", arch: "arm64" })
    expect(parseDevicePlatform("win32/x64")).toEqual({ os: "win32", arch: "x64" })
    expect(parseDevicePlatform(" linux / x86_64 ")).toEqual({ os: "linux", arch: "x86_64" })
    expect(parseDevicePlatform("linux")).toEqual({ os: "linux" })
    expect(parseDevicePlatform("linux/")).toEqual({ os: "linux" })
    for (const bad of [null, undefined, "", "   ", "/", "/x64", "linux/x64/extra", "ExampleClient/1.0", "ExampleApp/1.0 NetLib/2.0 OS/3.0"]) {
      expect(parseDevicePlatform(bad)).toEqual({})
    }
  })

  test("deviceToMachine requires a valid workerName and skips clients and legacy rows", () => {
    expect(
      deviceToMachine({
        id: "dev_1",
        name: "host-1",
        workerName: " worker-1 ",
        capability: "worker",
        platform: "linux/x64",
        status: { type: "online", version: "1.2.3" },
      }),
    ).toEqual({
      id: "worker-1",
      status: { type: "online", os: "linux", arch: "x64", version: "1.2.3" },
    })
    expect(
      deviceToMachine({
        id: "dev_2",
        workerName: "worker-2",
        capability: "worker",
        platform: "linux/x64",
        status: { type: "online", os: "darwin", arch: "arm64" },
      }),
    ).toEqual({
      id: "worker-2",
      status: { type: "online", os: "darwin", arch: "arm64" },
    })
    for (const invalid of [
      null,
      [],
      { id: "dev_3", name: "host-3", capability: "worker", status: { type: "online" } },
      { id: "dev_4", name: "host-4", workerName: "   ", capability: "worker", status: { type: "online" } },
      { id: "dev_5", name: "host-5", workerName: "local", capability: "worker", status: { type: "online" } },
      { id: "dev_6", name: "host-6", workerName: "c", capability: "worker", status: { type: "online" } },
      { id: "dev_7", name: "host-7", workerName: "dev_7", capability: "worker", status: { type: "online" } },
      { id: "dev_8", name: "host-8", workerName: "Worker-8", capability: "worker", status: { type: "online" } },
      { id: "dev_9", name: "host-9", workerName: "worker-9", capability: "client", status: { type: "online" } },
      { id: "old_1", name: "host-10", workerName: "worker-10", capability: "worker", legacy: true, status: { type: "online" } },
    ]) {
      expect(deviceToMachine(invalid)).toBeNull()
    }
  })

  test("normalizePairedMachines supports both device and legacy machine envelopes", () => {
    expect(
      normalizePairedMachines(
        {
          data: [
            { id: "worker-1", status: { type: "online", os: "linux", arch: "x64", version: "1.0.0" } },
            { id: "worker-2", status: { type: "unpaired" } },
            { id: "worker-3", status: { type: "incompatible", reason: { type: "protocol-error" } } },
            { id: "local", status: { type: "online" } },
            { id: "", status: { type: "online" } },
          ],
        },
        false,
      ),
    ).toEqual([
      { id: "worker-1", status: { type: "online", os: "linux", arch: "x64", version: "1.0.0" } },
      { id: "worker-2", status: { type: "unpaired" } },
      { id: "worker-3", status: { type: "incompatible" } },
    ])

    expect(
      normalizePairedMachines(
        [
          { id: "dev_1", name: "host-1", workerName: "worker-1", capability: "worker", platform: "linux", status: { type: "online" } },
          { id: "dev_2", name: "phone", capability: "client", platform: "ios", status: { type: "online" } },
        ],
        true,
      ),
    ).toEqual([{ id: "worker-1", status: { type: "online", os: "linux" } }])
  })

  test("isNotFoundResponse matches HTTP 404 and get_text_ready WireError 404", () => {
    expect(isNotFoundResponse({ ok: false, status: 404, error: "HTTP 404" })).toBe(true)
    expect(
      isNotFoundResponse({ ok: false, status: 0, error: "GET /api/experimental/machine: http status: 404" }),
    ).toBe(true)
    expect(
      isNotFoundResponse({ ok: false, status: 0, error: "GET /api/experimental/machine: missing: http status: 404" }),
    ).toBe(true)
    expect(isNotFoundResponse({ ok: false, status: 403, error: "HTTP 403" })).toBe(false)
    expect(isNotFoundResponse({ ok: false, status: 500, error: "HTTP 500" })).toBe(false)
    expect(
      isNotFoundResponse({ ok: false, status: 0, error: "GET /api/experimental/machine: http status: 403" }),
    ).toBe(false)
    expect(
      isNotFoundResponse({ ok: false, status: 0, error: "GET /api/experimental/machine: http status: 4040" }),
    ).toBe(false)
    expect(
      isNotFoundResponse({ ok: false, status: 0, error: "GET /api/experimental/machine: connection failed: refused" }),
    ).toBe(false)
    expect(isNotFoundResponse(null)).toBe(false)
  })
})

describe("rune/init.js direct polling path", () => {
  interface RecordedCall {
    method: string
    path: string
    body: any
    options: any
  }

  function makeSignal() {
    const listeners: Array<(...args: any[]) => void> = []
    return {
      Connect(fn: (...args: any[]) => void) {
        listeners.push(fn)
        return { Disconnect() {} }
      },
      Fire(...args: any[]) {
        for (const fn of listeners) fn(...args)
      },
    }
  }

  async function runFirstDirectPoll(
    handler: (call: RecordedCall) => any,
    initialState?: Record<string, unknown>,
  ) {
    const initPath = join(import.meta.dir, "init.js")
    const source = readFileSync(initPath, "utf8")
    const wrapper = new Script(
      `(function (require, module, exports, task) {\n${source}\n})`,
      { filename: initPath },
    ).runInThisContext()

    const calls: RecordedCall[] = []
    let shellSeq = 0
    let saveState: (() => any) | null = null
    let resolveDone!: () => void
    let releaseWait!: () => void
    const done = new Promise<void>((resolve) => {
      resolveDone = resolve
    })
    const waitGate = new Promise<void>((resolve) => {
      releaseWait = resolve
    })
    const spawned: Array<Promise<unknown>> = []
    const disposing = makeSignal()
    const task = {
      signal: { aborted: false },
      spawn(fn: () => Promise<unknown>) {
        const p = Promise.resolve().then(fn)
        spawned.push(p)
        return p
      },
      wait(sec: number) {
        if (sec >= 15) {
          resolveDone()
          return waitGate
        }
        return Promise.resolve()
      },
      cancel() {
        releaseWait()
      },
    }

    const pluginMod = { defineWindow: (fn: (ctx: any) => void) => fn }
    const uiMod = new Proxy({}, { get: () => () => ({}) })
    const localRequire = (id: string) => {
      if (id === "@opencode/plugin") return pluginMod
      if (id === "@opencode/ui") return uiMod
      if (id === "./probe") return require("./probe.js")
      if (id === "./parse") return require("./parse.js")
      if (id === "./sparkline") return require("./sparkline.js")
      throw new Error("Unexpected require: " + id)
    }

    const mod = { exports: {} as any }
    wrapper(localRequire, mod, mod.exports, task)

    const services: Record<string, any> = {
      Server: {
        EncodeUri: (s: string) => encodeURIComponent(s),
        OnEvent: () => makeSignal(),
        async RequestAsync(method: string, path: string, body: any, options: any) {
          const call = { method, path, body, options }
          calls.push(call)
          if (method === "POST" && path === "/api/rpc/boxes/snapshot") {
            return { ok: false, status: 404, json: null, text: "", error: "HTTP 404" }
          }
          if (method === "POST" && path === "/api/shell") {
            shellSeq += 1
            return { ok: true, status: 200, json: { data: { id: `sh-${shellSeq}`, status: "exited" } }, text: "" }
          }
          if (method === "GET" && path.startsWith("/api/shell/") && path.includes("/output?")) {
            // Omit os/arch so rows keep the values derived from discovery/platform.
            const output = "cores=4\nload1=0.5\n"
            return { ok: true, status: 200, json: { data: { output, cursor: output.length, size: output.length } }, text: "" }
          }
          if (method === "DELETE" && path.startsWith("/api/shell/")) {
            return { ok: true, status: 200, json: { data: { ok: true } }, text: "" }
          }
          return handler(call)
        },
      },
      Servers: {
        List: () => [{ key: "srv-1", name: "Primary", state: "ready" }],
        Current: () => "srv-1",
        Changed: makeSignal(),
      },
      Dialog: { IsOpen: () => true, Open() {}, Close() {} },
      Images: { FromSvg: () => 1, Release() {}, State: () => "ready" },
      Theme: { Changed: makeSignal(), Resolve: () => "#000000", IsDark: () => false },
    }

    const ctx = {
      GetService: (name: string) => services[name],
      CreateSignal: makeSignal,
      BindHotState(save: () => any, restore: (saved: any) => void) {
        saveState = save
        if (initialState) restore(initialState)
      },
      AddTitlebarItem() {},
      AddCommand() {},
      AddDialog() {},
      Disposing: disposing,
    }

    mod.exports(ctx)
    await done
    const snapshot = saveState!()
    task.signal.aborted = true
    disposing.Fire()
    releaseWait()
    await Promise.allSettled(spawned)
    return { calls, machines: snapshot.machines as any[] }
  }

  test("falls back to /api/experimental/device on 404 with explicit timeout and probes by workerName", async () => {
    const { calls, machines } = await runFirstDirectPoll(
      (call) => {
        if (call.path === "/api/experimental/machine") {
          return { ok: false, status: 404, json: null, text: "", error: "HTTP 404" }
        }
        if (call.path === "/api/experimental/device") {
          return {
            ok: true,
            status: 200,
            json: {
              data: [
                {
                  id: "dev_1",
                  name: "host-1",
                  workerName: "worker-1",
                  capability: "worker",
                  platform: "linux/x64",
                  status: { type: "online", version: "1.2.3", connection: { type: "p2p", route: { path: "direct", rtt: 12 } } },
                },
                {
                  id: "dev_2",
                  name: "host-2",
                  workerName: "worker-2",
                  capability: "worker",
                  platform: "linux",
                  status: { type: "online" },
                },
                {
                  id: "dev_3",
                  name: "host-3",
                  workerName: "worker-3",
                  capability: "worker",
                  platform: null,
                  status: { type: "offline" },
                },
                {
                  id: "dev_4",
                  name: "host-4",
                  workerName: "worker-4",
                  capability: "worker",
                  platform: "darwin/arm64",
                  status: { type: "incompatible", reason: { type: "protocol-mismatch", worker: 4, server: 5 } },
                },
                { id: "dev_5", name: "host-5", capability: "worker", platform: "linux/x64", status: { type: "online" } },
                { id: "dev_6", name: "host-6", workerName: "local", capability: "worker", status: { type: "online" } },
                { id: "dev_7", name: "phone", capability: "client", platform: "ios", status: { type: "online" } },
                { id: "old_1", name: null, capability: "client", legacy: true, platform: "ExampleClient/1.0", status: { type: "offline" } },
              ],
            },
            text: "",
          }
        }
        throw new Error("Unexpected call: " + call.method + " " + call.path)
      },
      {
        machines: [
          { key: "srv-1/worker-2", id: "worker-2", server: "srv-1", os: "Linux", arch: "arm64", version: "1.0.0" },
          { key: "srv-1/worker-3", id: "worker-3", server: "srv-1", os: "Darwin", arch: "arm64", version: "1.1.0" },
        ],
      },
    )

    const listCalls = calls.filter((c) => c.path.startsWith("/api/experimental/"))
    expect(listCalls).toEqual([
      { method: "GET", path: "/api/experimental/machine", body: null, options: { server: "srv-1", timeout: 10 } },
      { method: "GET", path: "/api/experimental/device", body: null, options: { server: "srv-1", timeout: 10 } },
    ])

    const shellCwds = calls
      .filter((c) => c.method === "POST" && c.path === "/api/shell")
      .map((c) => c.body.cwd ?? null)
    expect(shellCwds).toEqual([null, "worker-1:~", "worker-2:~"])

    expect(
      machines.map((m) => ({
        id: m.id,
        name: m.name,
        kind: m.kind,
        status: m.status,
        os: m.os,
        arch: m.arch,
        version: m.version,
      })),
    ).toEqual([
      { id: "local", name: "Primary", kind: "server", status: "online", os: undefined, arch: undefined, version: undefined },
      { id: "worker-1", name: "worker-1", kind: "machine", status: "online", os: "linux", arch: "x64", version: "1.2.3" },
      { id: "worker-2", name: "worker-2", kind: "machine", status: "online", os: "linux", arch: "arm64", version: "1.0.0" },
      { id: "worker-3", name: "worker-3", kind: "machine", status: "offline", os: "Darwin", arch: "arm64", version: "1.1.0" },
      { id: "worker-4", name: "worker-4", kind: "machine", status: "incompatible", os: "darwin", arch: "arm64", version: undefined },
    ])
  })

  test("falls back on status-0 WireError 404 from older hosts that ignore timeout", async () => {
    const { calls, machines } = await runFirstDirectPoll((call) => {
      if (call.path === "/api/experimental/machine") {
        return { ok: false, status: 0, json: null, text: "", error: "GET /api/experimental/machine: http status: 404" }
      }
      if (call.path === "/api/experimental/device") {
        return {
          ok: true,
          status: 200,
          json: {
            data: [{ id: "dev_1", name: "host-1", workerName: "worker-1", capability: "worker", platform: "linux/x64", status: { type: "offline" } }],
          },
          text: "",
        }
      }
      throw new Error("Unexpected call: " + call.method + " " + call.path)
    })

    expect(calls.filter((c) => c.path.startsWith("/api/experimental/")).map((c) => c.path)).toEqual([
      "/api/experimental/machine",
      "/api/experimental/device",
    ])
    expect(machines.map((m) => m.id)).toEqual(["local", "worker-1"])
  })

  test("keeps legacy /api/experimental/machine and skips fallback on non-404 errors", async () => {
    const legacy = await runFirstDirectPoll((call) => {
      if (call.path === "/api/experimental/machine") {
        return {
          ok: true,
          status: 200,
          json: {
            data: [
              { id: "worker-1", status: { type: "online", os: "darwin", arch: "arm64", version: "1.0.0" } },
              { id: "local", status: { type: "online" } },
            ],
          },
          text: "",
        }
      }
      throw new Error("Unexpected call: " + call.method + " " + call.path)
    })
    expect(legacy.calls.filter((c) => c.path.startsWith("/api/experimental/")).map((c) => c.path)).toEqual([
      "/api/experimental/machine",
    ])
    expect(legacy.machines.map((m) => m.id)).toEqual(["local", "worker-1"])

    for (const failure of [
      { ok: false, status: 403, json: null, text: "", error: "HTTP 403" },
      { ok: false, status: 500, json: null, text: "", error: "HTTP 500" },
      { ok: false, status: 0, json: null, text: "", error: "GET /api/experimental/machine: connection failed: refused" },
    ]) {
      const res = await runFirstDirectPoll((call) => {
        if (call.path === "/api/experimental/machine") return failure
        throw new Error("Unexpected fallback call: " + call.path)
      })
      expect(res.calls.filter((c) => c.path.startsWith("/api/experimental/")).map((c) => c.path)).toEqual([
        "/api/experimental/machine",
      ])
      expect(res.machines.map((m) => m.id)).toEqual(["local"])
    }
  })
})
