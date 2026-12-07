import { describe, expect, test } from "bun:test"

import {
  OLD_SERVER_ERROR,
  buildLegacyWorkerBusyScript,
  buildSshArgs,
  buildTaskAliveScript,
  buildTaskKillScript,
  createDefaultTransport,
  discoverLocalServer,
} from "./transport.ts"
import type { BoxRow } from "./types.ts"

type Box = Pick<BoxRow, "key" | "transport" | "address">

function makeBox(transport: Box["transport"], address: string | null, key = transport): Box {
  return { key, transport, address }
}

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json" },
  })
}

describe("local transport", () => {
  test("runs a script through /bin/sh", async () => {
    const transport = createDefaultTransport({
      fetchImpl: (() => Promise.reject(new Error("network disabled"))) as unknown as typeof fetch,
    })
    const output = await transport.runOnBox(makeBox("local", null), "echo hello")
    expect(output).toBe("hello\n")
  })

  test("kills a command that exceeds its timeout", async () => {
    const transport = createDefaultTransport({
      fetchImpl: (() => Promise.reject(new Error("network disabled"))) as unknown as typeof fetch,
    })
    const started = Date.now()
    await expect(
      transport.runOnBox(makeBox("local", null), "sleep 5", { timeoutMs: 100 }),
    ).rejects.toThrow(/timed out/i)
    expect(Date.now() - started).toBeLessThan(2_000)
  })
})

describe("paired transport", () => {
  test("creates a shell on the machine, polls, pages output, and deletes it", async () => {
    const calls: { method: string; url: string; body?: unknown }[] = []
    let statusPolls = 0

    const fetchImpl = (async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input)
      const method = init?.method ?? "GET"
      const body = typeof init?.body === "string" ? JSON.parse(init.body) : undefined
      calls.push({ method, url, body })

      if (method === "POST" && url.endsWith("/api/shell")) {
        return jsonResponse({ data: { id: "sh1", status: "running" } })
      }
      if (method === "GET" && url.endsWith("/api/shell/sh1")) {
        statusPolls += 1
        return jsonResponse({ data: { status: statusPolls >= 2 ? "exited" : "running" } })
      }
      if (method === "GET" && url.includes("/api/shell/sh1/output?cursor=")) {
        const cursor = Number(new URL(url).searchParams.get("cursor"))
        if (cursor === 0) return jsonResponse({ data: { output: "hello ", cursor: 6, size: 11 } })
        return jsonResponse({ data: { output: "world", cursor: 11, size: 11 } })
      }
      if (method === "DELETE" && url.endsWith("/api/shell/sh1")) {
        return jsonResponse({ data: { ok: true } })
      }
      return jsonResponse({ error: "unexpected request " + method + " " + url }, 500)
    }) as unknown as typeof fetch

    const transport = createDefaultTransport({ serverUrl: "http://stub", fetchImpl })
    const output = await transport.runOnBox(makeBox("paired", "mac", "mac"), "echo probe")

    expect(output).toBe("hello world")
    const post = calls.find((call) => call.method === "POST" && call.url.endsWith("/api/shell"))
    expect(post?.body).toEqual({ command: "echo probe", cwd: "mac:~" })
    expect(calls.filter((call) => call.method === "DELETE").length).toBe(1)
    expect(statusPolls).toBeGreaterThanOrEqual(2)
  })

  test("always deletes the shell even when polling fails", async () => {
    let deleted = false
    const fetchImpl = (async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input)
      const method = init?.method ?? "GET"
      if (method === "POST" && url.endsWith("/api/shell")) {
        return jsonResponse({ data: { id: "sh2", status: "running" } })
      }
      if (method === "GET" && url.endsWith("/api/shell/sh2")) {
        return jsonResponse({ message: "poll exploded" }, 500)
      }
      if (method === "DELETE" && url.endsWith("/api/shell/sh2")) {
        deleted = true
        return jsonResponse({ data: { ok: true } })
      }
      return jsonResponse({ error: "unexpected" }, 500)
    }) as unknown as typeof fetch

    const transport = createDefaultTransport({ serverUrl: "http://stub", fetchImpl })
    await expect(transport.runOnBox(makeBox("paired", "mac"), "probe")).rejects.toThrow(
      /poll exploded/,
    )
    expect(deleted).toBe(true)
  })

  test("throws when the shell exits non-zero and still deletes it", async () => {
    let deleted = false
    const calls: string[] = []
    const fetchImpl = (async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input)
      const method = init?.method ?? "GET"
      calls.push(method + " " + url)
      if (method === "POST" && url.endsWith("/api/shell")) {
        return jsonResponse({ data: { id: "sh3", status: "running" } })
      }
      if (method === "GET" && url.endsWith("/api/shell/sh3")) {
        return jsonResponse({ data: { status: "exited", exitCode: 1 } })
      }
      if (method === "GET" && url.includes("/api/shell/sh3/output")) {
        return jsonResponse({ data: { output: "boom\n", cursor: 5, size: 5 } })
      }
      if (method === "DELETE" && url.endsWith("/api/shell/sh3")) {
        deleted = true
        return jsonResponse({ data: { ok: true } })
      }
      return jsonResponse({ error: "unexpected request " + method + " " + url }, 500)
    }) as unknown as typeof fetch

    const transport = createDefaultTransport({ serverUrl: "http://stub", fetchImpl })
    await expect(transport.runOnBox(makeBox("paired", "mac"), "false")).rejects.toThrow(
      /exit code 1/,
    )
    expect(deleted).toBe(true)
    expect(calls.some((call) => call.startsWith("DELETE"))).toBe(true)
  })

  test("maps an old server's spawn failure to OLD_SERVER_ERROR", async () => {
    const calls: string[] = []
    const fetchImpl = (async (input: RequestInfo | URL, init?: RequestInit) => {
      calls.push((init?.method ?? "GET") + " " + String(input))
      return jsonResponse({ message: "failed to spawn shell" }, 400)
    }) as unknown as typeof fetch

    const transport = createDefaultTransport({ serverUrl: "http://stub", fetchImpl })
    await expect(transport.runOnBox(makeBox("paired", "mac"), "probe")).rejects.toThrow(
      OLD_SERVER_ERROR,
    )
    expect(calls.some((call) => call.startsWith("DELETE"))).toBe(false)
  })
})

describe("paired machine listing", () => {
  test("parses the data envelope", async () => {
    const machine = {
      id: "mac",
      status: {
        type: "online",
        os: "darwin",
        arch: "arm64",
        version: "1.2.3",
        connection: { type: "tailscale", route: { path: "ts", rtt: 42 } },
      },
    }
    const fetchImpl = (async () => jsonResponse({ data: [machine] })) as unknown as typeof fetch
    const transport = createDefaultTransport({ serverUrl: "http://stub", fetchImpl })
    expect(await transport.listPairedMachines()).toEqual([machine])
  })

  test("returns an empty list on 404", async () => {
    const fetchImpl = (async () =>
      new Response("not found", { status: 404 })) as unknown as typeof fetch
    const transport = createDefaultTransport({ serverUrl: "http://stub", fetchImpl })
    expect(await transport.listPairedMachines()).toEqual([])
  })

  test("invalidates cached discovery after a 401 and retries once", async () => {
    const previousUrl = process.env.OPENCODE_SERVER_URL
    const seen: string[] = []
    const machine = { id: "mac", status: { type: "online" } }

    const fetchImpl = (async (input: RequestInfo | URL) => {
      const url = String(input)
      seen.push(url)
      if (seen.length === 1) {
        // Simulate the server restarting on a new port: re-discovery must pick
        // up the new service.json instead of reusing the cached URL.
        process.env.OPENCODE_SERVER_URL = "http://stub-fresh"
        return new Response("unauthorized", { status: 401 })
      }
      return jsonResponse({ data: [machine] })
    }) as unknown as typeof fetch

    process.env.OPENCODE_SERVER_URL = "http://stub-stale"
    try {
      const transport = createDefaultTransport({ fetchImpl })
      expect(await transport.listPairedMachines()).toEqual([machine])
      expect(seen).toEqual([
        "http://stub-stale/api/experimental/machine",
        "http://stub-fresh/api/experimental/machine",
      ])
    } finally {
      if (previousUrl === undefined) delete process.env.OPENCODE_SERVER_URL
      else process.env.OPENCODE_SERVER_URL = previousUrl
    }
  })
})

describe("session parent", () => {
  test("returns the parent session id from the data envelope", async () => {
    let seen = ""
    const fetchImpl = (async (input: RequestInfo | URL) => {
      seen = String(input)
      return jsonResponse({ data: { id: "ses child/1", parentID: "ses_parent" } })
    }) as unknown as typeof fetch

    const transport = createDefaultTransport({ serverUrl: "http://stub", fetchImpl })
    expect(await transport.getSessionParent!("ses child/1")).toBe("ses_parent")
    expect(seen).toBe("http://stub/api/session/ses%20child%2F1")
  })

  test("returns null without a parent, and for a 404 or an error", async () => {
    const fetchImpl = (async (input: RequestInfo | URL) => {
      const id = decodeURIComponent(String(input).split("/api/session/")[1] ?? "")
      if (id === "no-parent") return jsonResponse({ data: { id } })
      if (id === "empty-parent") return jsonResponse({ data: { parentID: "" } })
      if (id === "gone") return new Response("not found", { status: 404 })
      return jsonResponse({ message: "exploded" }, 500)
    }) as unknown as typeof fetch

    const transport = createDefaultTransport({ serverUrl: "http://stub", fetchImpl })
    const getSessionParent = transport.getSessionParent!

    expect(await getSessionParent("no-parent")).toBeNull()
    expect(await getSessionParent("empty-parent")).toBeNull()
    expect(await getSessionParent("gone")).toBeNull()
    expect(await getSessionParent("broken")).toBeNull()
  })
})

describe("server discovery", () => {
  test("normalizes an override URL", async () => {
    const { baseUrl } = await discoverLocalServer("http://127.0.0.1:1234/")
    expect(baseUrl).toBe("http://127.0.0.1:1234")
  })

  test("getServerInfo invalidates cached discovery after a 401 and retries once", async () => {
    const previousUrl = process.env.OPENCODE_SERVER_URL
    const seen: string[] = []

    const fetchImpl = (async (input: RequestInfo | URL) => {
      const url = String(input)
      seen.push(url)
      if (seen.length === 1) {
        process.env.OPENCODE_SERVER_URL = "http://stub-fresh"
        return new Response("unauthorized", { status: 401 })
      }
      return jsonResponse({ data: { hostname: "fresh-box", version: "9.9.9" } })
    }) as unknown as typeof fetch

    process.env.OPENCODE_SERVER_URL = "http://stub-stale"
    try {
      const transport = createDefaultTransport({ fetchImpl })
      expect(await transport.getServerInfo()).toEqual({
        hostname: "fresh-box",
        version: "9.9.9",
      })
      expect(seen).toEqual(["http://stub-stale/api/info", "http://stub-fresh/api/info"])
    } finally {
      if (previousUrl === undefined) delete process.env.OPENCODE_SERVER_URL
      else process.env.OPENCODE_SERVER_URL = previousUrl
    }
  })

  test("getServerInfo invalidates cached discovery after a network error and retries", async () => {
    const previousUrl = process.env.OPENCODE_SERVER_URL
    let attempts = 0

    const fetchImpl = (async () => {
      attempts += 1
      if (attempts === 1) {
        process.env.OPENCODE_SERVER_URL = "http://stub-fresh"
        throw new Error("connection refused")
      }
      return jsonResponse({ data: { hostname: "fresh-box" } })
    }) as unknown as typeof fetch

    process.env.OPENCODE_SERVER_URL = "http://stub-stale"
    try {
      const transport = createDefaultTransport({ fetchImpl })
      expect(await transport.getServerInfo()).toEqual({ hostname: "fresh-box" })
      expect(attempts).toBe(2)
    } finally {
      if (previousUrl === undefined) delete process.env.OPENCODE_SERVER_URL
      else process.env.OPENCODE_SERVER_URL = previousUrl
    }
  })
})

describe("buildSshArgs", () => {
  test("emits the hardened golden argv", () => {
    expect(buildSshArgs("mac", "/tmp/opencode/ssh-cm/abcdef")).toEqual([
      "ssh",
      "-T",
      "-o",
      "BatchMode=yes",
      "-o",
      "ConnectTimeout=5",
      "-o",
      "ServerAliveInterval=5",
      "-o",
      "ServerAliveCountMax=2",
      "-o",
      "ClearAllForwardings=yes",
      "-o",
      "ControlMaster=auto",
      "-o",
      "ControlPath=/tmp/opencode/ssh-cm/abcdef",
      "-o",
      "ControlPersist=120",
      "--",
      "mac",
      "sh -s",
    ])
  })

  test("rejects option injection and whitespace", () => {
    expect(() => buildSshArgs("-oProxyCommand=evil", "/tmp/x")).toThrow(/Invalid SSH target/)
    expect(() => buildSshArgs("mac book", "/tmp/x")).toThrow(/Invalid SSH target/)
    expect(() => buildSshArgs("mac\nrm -rf /", "/tmp/x")).toThrow(/Invalid SSH target/)
    expect(() => buildSshArgs("", "/tmp/x")).toThrow(/empty/)
  })
})
describe("shell lifecycle", () => {
  test("startShell scopes the cwd to the box and returns the handle", async () => {
    let posted: { method: string; url: string; body?: unknown } | undefined
    const fetchImpl = (async (input: RequestInfo | URL, init?: RequestInit) => {
      posted = {
        method: init?.method ?? "GET",
        url: String(input),
        body: typeof init?.body === "string" ? JSON.parse(init.body) : undefined,
      }
      return jsonResponse({ data: { id: "sh9", status: "running", pid: 42 } })
    }) as unknown as typeof fetch

    const transport = createDefaultTransport({ serverUrl: "http://stub", fetchImpl })
    const handle = await transport.startShell!("mac", "echo hi", "")

    expect(handle).toEqual({ id: "sh9", status: "running", pid: 42 })
    expect(posted).toEqual({
      method: "POST",
      url: "http://stub/api/shell",
      body: { command: "echo hi", cwd: "mac:~" },
    })

    await transport.startShell!("mac", "echo hi", "/tmp/work")
    expect(posted?.body).toEqual({ command: "echo hi", cwd: "mac:/tmp/work" })
  })

  test("startShell maps an old server's spawn failure to OLD_SERVER_ERROR", async () => {
    const fetchImpl = (async () =>
      jsonResponse({ message: "failed to spawn shell" }, 400)) as unknown as typeof fetch
    const transport = createDefaultTransport({ serverUrl: "http://stub", fetchImpl })
    await expect(transport.startShell!("mac", "echo hi", "")).rejects.toThrow(OLD_SERVER_ERROR)
  })

  test("getShell reads running and exited shells, preferring the exit field", async () => {
    const fetchImpl = (async (input: RequestInfo | URL) => {
      const id = decodeURIComponent(String(input).split("/api/shell/")[1] ?? "")
      if (id === "run") return jsonResponse({ data: { status: "running", pid: 7 } })
      if (id === "ok") return jsonResponse({ data: { status: "exited", exit: 0 } })
      if (id === "fail") return jsonResponse({ data: { status: "exited", exit: 2 } })
      if (id === "legacy") return jsonResponse({ data: { status: "exited", exitCode: 3 } })
      return new Response("not found", { status: 404 })
    }) as unknown as typeof fetch

    const transport = createDefaultTransport({ serverUrl: "http://stub", fetchImpl })
    const getShell = transport.getShell!

    expect(await getShell("run")).toEqual({ status: "running", exitCode: null, pid: 7 })
    expect(await getShell("ok")).toEqual({ status: "exited", exitCode: 0 })
    expect(await getShell("fail")).toEqual({ status: "exited", exitCode: 2 })
    expect(await getShell("legacy")).toEqual({ status: "exited", exitCode: 3 })
    expect(await getShell("gone")).toEqual({ status: "missing", exitCode: null })
  })

  test("getShell maps timeout and killed statuses to failed", async () => {
    const fetchImpl = (async (input: RequestInfo | URL) => {
      const id = decodeURIComponent(String(input).split("/api/shell/")[1] ?? "")
      if (id === "timeout") return jsonResponse({ data: { status: "timeout" } })
      if (id === "killed") return jsonResponse({ data: { status: "killed" } })
      return new Response("not found", { status: 404 })
    }) as unknown as typeof fetch

    const transport = createDefaultTransport({ serverUrl: "http://stub", fetchImpl })
    const getShell = transport.getShell!

    expect(await getShell("timeout")).toEqual({ status: "failed", exitCode: null })
    expect(await getShell("killed")).toEqual({ status: "failed", exitCode: null })
  })

  test("readShellOutput passes cursor and limit and returns the page", async () => {
    let seen = ""
    const fetchImpl = (async (input: RequestInfo | URL) => {
      seen = String(input)
      return jsonResponse({ data: { output: "abc", cursor: 5, size: 9 } })
    }) as unknown as typeof fetch

    const transport = createDefaultTransport({ serverUrl: "http://stub", fetchImpl })
    const page = await transport.readShellOutput!("sh 1", { cursor: 2, limit: 50 })

    expect(seen).toBe("http://stub/api/shell/sh%201/output?cursor=2&limit=50")
    expect(page).toEqual({ output: "abc", cursor: 5, size: 9 })
  })

  test("deleteShell sends DELETE and ignores a missing shell", async () => {
    const calls: { method: string; url: string }[] = []
    const fetchImpl = (async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input)
      const method = init?.method ?? "GET"
      calls.push({ method, url })
      if (url.endsWith("/api/shell/gone")) return new Response("not found", { status: 404 })
      return jsonResponse({ data: { ok: true } })
    }) as unknown as typeof fetch

    const transport = createDefaultTransport({ serverUrl: "http://stub", fetchImpl })
    await transport.deleteShell!("sh1")
    await transport.deleteShell!("gone")

    expect(calls).toEqual([
      { method: "DELETE", url: "http://stub/api/shell/sh1" },
      { method: "DELETE", url: "http://stub/api/shell/gone" },
    ])
  })
})

describe("paired transport exit field", () => {
  test("a paired run succeeds with exit: 0 and fails with exit: 2", async () => {
    const fetchImpl = (async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input)
      const method = init?.method ?? "GET"
      if (method === "POST" && url.endsWith("/api/shell")) {
        const command = JSON.parse(String(init?.body)).command
        return jsonResponse({
          data: { id: command === "good" ? "ok" : "bad", status: "running" },
        })
      }
      if (method === "GET" && url.endsWith("/api/shell/ok")) {
        return jsonResponse({ data: { status: "exited", exit: 0 } })
      }
      if (method === "GET" && url.endsWith("/api/shell/bad")) {
        return jsonResponse({ data: { status: "exited", exit: 2 } })
      }
      if (method === "GET" && url.includes("/output")) {
        return jsonResponse({ data: { output: "done\n", cursor: 5, size: 5 } })
      }
      if (method === "DELETE") return jsonResponse({ data: { ok: true } })
      return jsonResponse({ error: "unexpected request " + method + " " + url }, 500)
    }) as unknown as typeof fetch

    const transport = createDefaultTransport({ serverUrl: "http://stub", fetchImpl })
    expect(await transport.runOnBox(makeBox("paired", "mac"), "good")).toBe("done\n")
    await expect(transport.runOnBox(makeBox("paired", "mac"), "bad")).rejects.toThrow(
      /exit code 2/,
    )
  })
})

async function runShellScript(script: string): Promise<string> {
  const proc = Bun.spawn(["/bin/sh", "-c", script], { stdout: "pipe", stderr: "pipe" })
  const output = await new Response(proc.stdout).text()
  await proc.exited
  return output
}

describe("task lifecycle scripts", () => {
  test("rejects task ids that could escape the shell literal", () => {
    for (const invalid of ["", "a b", "a'b", "../x", "$(id)", "a;b", "a\nb"]) {
      expect(() => buildTaskAliveScript(invalid)).toThrow(/Invalid task id/)
      expect(() => buildTaskKillScript(invalid)).toThrow(/Invalid task id/)
    }
  })

  test("legacy busy script is read-only and prints a BUSY flag", async () => {
    const output = await runShellScript(buildLegacyWorkerBusyScript())
    expect(output).toMatch(/^BUSY=[01]\n$/)

    const fromRepoRoot = Bun.spawn(["/bin/sh", "-c", buildLegacyWorkerBusyScript()], {
      cwd: "/",
      stdout: "pipe",
      stderr: "pipe",
    })
    const text = await new Response(fromRepoRoot.stdout).text()
    expect(await fromRepoRoot.exited).toBe(0)
    expect(text).toMatch(/^BUSY=[01]\n$/)
  })

  test("alive and kill scripts are no-ops when nothing matches", async () => {
    const taskId = "missing-task-" + process.pid + "-" + Date.now()
    expect(await runShellScript(buildTaskAliveScript(taskId))).toBe("ALIVE=0\n")
    expect(await runShellScript(buildTaskKillScript(taskId))).toBe("KILLED=0\n")
  })

  test("kill script sees and terminates a marked process", async () => {
    if (process.platform !== "linux") return
    const taskId = "test-task-" + process.pid + "-" + Date.now()
    const child = Bun.spawn(["/bin/sleep", "30"], {
      env: { ...process.env, OPENCODE_TASK_ID: taskId },
    })
    try {
      expect(await runShellScript(buildTaskAliveScript(taskId))).toBe("ALIVE=1\n")
      expect(await runShellScript(buildTaskKillScript(taskId))).toBe("KILLED=1\n")
      await child.exited
      expect(await runShellScript(buildTaskAliveScript(taskId))).toBe("ALIVE=0\n")
    } finally {
      child.kill(9)
    }
  })
})