import { describe, expect, test } from "bun:test"
import { spawnSync } from "node:child_process"
import { mkdirSync, rmSync, statSync, writeFileSync } from "node:fs"
import net from "node:net"
import { join } from "node:path"
import {
  DOCKER_PROXY_JS,
  assertSafeTaskId,
  buildCgroupAliveScript,
  buildCgroupCleanupScript,
  buildIdleBoxSweepScript,
  taskProxySocketName,
  taskProxyUnitName,
  taskSliceName,
  wrapCommandInTaskScope,
} from "./cgroup.ts"

const TMP = "/tmp/opencode"
const TASK = "tsk_abc123"

/** Run `sh -n` over a generated script and return stderr, or null when valid. */
function syntaxError(script: string): string | null {
  mkdirSync(TMP, { recursive: true })
  const file = join(TMP, `cgroup-syntax-${process.pid}-${Math.random().toString(36).slice(2)}.sh`)
  writeFileSync(file, script)
  try {
    const result = spawnSync("sh", ["-n", file], { encoding: "utf8" })
    return result.status === 0 ? null : result.stderr || `sh -n exited ${result.status}`
  } finally {
    rmSync(file, { force: true })
  }
}

interface CapturedRequest {
  head: string
  body: string
  raw: string
}

/** A fake Docker daemon on a Unix socket that records one request per connection. */
function startUpstream(sockPath: string) {
  const requests: CapturedRequest[] = []
  const sockets = new Set<net.Socket>()
  const server = net.createServer((socket) => {
    sockets.add(socket)
    socket.on("close", () => sockets.delete(socket))
    socket.on("error", () => {})
    let buf = Buffer.alloc(0)
    const onData = (chunk: Buffer) => {
      buf = Buffer.concat([buf, chunk])
      const end = buf.indexOf("\r\n\r\n")
      if (end < 0) return
      const head = buf.subarray(0, end).toString("latin1")
      const headers: Record<string, string> = {}
      for (const line of head.split("\r\n").slice(1)) {
        const at = line.indexOf(":")
        if (at > 0) headers[line.slice(0, at).trim().toLowerCase()] = line.slice(at + 1).trim()
      }
      const length = Number.parseInt(headers["content-length"] || "0", 10) || 0
      if (buf.length < end + 4 + length) return
      socket.removeListener("data", onData)
      const body = buf.subarray(end + 4, end + 4 + length).toString("utf8")
      requests.push({ head, body, raw: buf.subarray(0, end + 4 + length).toString("latin1") })
      const payload = body.length > 0 ? '{"Id":"ok"}' : "OK"
      socket.end(
        "HTTP/1.1 200 OK\r\n" +
          "Content-Type: application/json\r\n" +
          "Content-Length: " +
          Buffer.byteLength(payload) +
          "\r\nConnection: close\r\n\r\n" +
          payload,
      )
    }
    socket.on("data", onData)
  })
  return { server, requests, sockets }
}

/** One request/response over a Unix socket, resolving when the peer closes. */
function call(sockPath: string, payload: string): Promise<string> {
  return new Promise((resolve, reject) => {
    const socket = net.connect(sockPath)
    const chunks: Buffer[] = []
    const timer = setTimeout(() => {
      socket.destroy()
      reject(new Error("client timed out"))
    }, 5000)
    socket.on("connect", () => socket.write(payload))
    socket.on("data", (chunk) => chunks.push(chunk))
    socket.on("end", () => {
      clearTimeout(timer)
      resolve(Buffer.concat(chunks).toString("utf8"))
    })
    socket.on("error", (err) => {
      clearTimeout(timer)
      reject(err)
    })
  })
}

async function waitForSocket(path: string, timeoutMs = 8000): Promise<void> {
  const start = Date.now()
  while (Date.now() - start < timeoutMs) {
    try {
      if (statSync(path).isSocket()) return
    } catch {}
    await Bun.sleep(20)
  }
  throw new Error("socket never appeared: " + path)
}

describe("task ids", () => {
  test("slice and proxy socket names are derived from the id", () => {
    expect(assertSafeTaskId(TASK)).toBe(TASK)
    expect(taskSliceName(TASK)).toBe("opencode-task-tsk-abc123.slice")
    expect(taskProxySocketName(TASK)).toBe("opencode-docker-tsk-abc123.sock")
    expect(taskSliceName("a_b-c")).toBe("opencode-task-a-b-c.slice")
  })

  test("unsafe ids are rejected everywhere", () => {
    for (const bad of ["; rm -rf /", "../x", "", "a b", "a\nb", "a".repeat(81), "$(id)"]) {
      expect(() => assertSafeTaskId(bad)).toThrow()
      expect(() => taskSliceName(bad)).toThrow()
      expect(() => taskProxySocketName(bad)).toThrow()
      expect(() => wrapCommandInTaskScope(bad, "echo hi")).toThrow()
      expect(() => buildCgroupAliveScript(bad)).toThrow()
      expect(() => buildCgroupCleanupScript(bad)).toThrow()
    }
  })
})

describe("task scope wrappers", () => {
  test("generated scripts are valid POSIX sh", () => {
    const scripts = [
      wrapCommandInTaskScope(TASK, "echo hi"),
      wrapCommandInTaskScope(TASK, "echo 'one' && printf '%s\\n' two", { dockerProxy: true }),
      wrapCommandInTaskScope(TASK, "make test", { os: "darwin" }),
      buildCgroupAliveScript(TASK),
      buildCgroupCleanupScript(TASK),
      buildCgroupCleanupScript(TASK, { sweepUnlabelled: true }),
      buildIdleBoxSweepScript(),
    ]
    for (const script of scripts) expect(syntaxError(script)).toBeNull()
  })

  test("Linux runs the command in the task slice", () => {
    const script = wrapCommandInTaskScope(TASK, "echo hi")
    expect(script).toContain("export OPENCODE_TASK_ID='tsk_abc123'")
    expect(script).toContain("export TESTCONTAINERS_RYUK_DISABLED=true")
    expect(script).toContain(
      "systemd-run --user --quiet --scope --slice=opencode-task-tsk-abc123.slice -- sh -c 'echo hi'",
    )
    expect(script).not.toContain("opencode-docker-proxy.js")
  })

  test("dockerProxy writes, starts and exports the proxy socket", () => {
    const script = wrapCommandInTaskScope(TASK, "docker ps", { dockerProxy: true, os: "linux" })
    expect(script).toContain('export DOCKER_HOST="unix://$sock"')
    expect(script).toContain(
      "nohup env -u OPENCODE_TASK_ID 'OPENCODE_DOCKER_PROXY_TASK=tsk_abc123' bun /tmp/opencode-docker-proxy.js \"$sock\" 'tsk_abc123'",
    )
    expect(script).toContain("sleep 0.1")
    const b64 = /printf %s '([A-Za-z0-9+/=]+)'/.exec(script)?.[1]
    expect(b64).toBeDefined()
    expect(Buffer.from(b64!, "base64").toString("utf8")).toBe(DOCKER_PROXY_JS)
  })

  test("macOS skips systemd", () => {
    const script = wrapCommandInTaskScope(TASK, "make test", { os: "darwin" })
    expect(script).not.toContain("systemd-run")
    expect(script).toContain("export OPENCODE_TASK_ID='tsk_abc123'")
    expect(script).toContain("make test")
  })

  test("scripts carry the task filter", () => {
    expect(buildCgroupAliveScript(TASK)).toContain("label=opencode.task=tsk_abc123")
    expect(buildCgroupCleanupScript(TASK)).toContain("docker rm -f")
    expect(buildCgroupCleanupScript(TASK)).toContain("echo CLEANED=1")
    expect(buildIdleBoxSweepScript()).toContain("--filter label=opencode.task")
    expect(buildIdleBoxSweepScript()).toContain("echo SWEEP=ok")
  })
})

describe("docker proxy isolation and sweeps", () => {
  test("taskProxyUnitName derives a per-task service unit", () => {
    expect(taskProxyUnitName(TASK)).toBe("opencode-task-tsk-abc123-proxy.service")
    expect(taskProxyUnitName("a_b")).toBe("opencode-task-a-b-proxy.service")
    for (const bad of ["; rm -rf /", "../x", "", "a b"]) expect(() => taskProxyUnitName(bad)).toThrow()
  })

  test("the proxy runs as its own unit inside the task slice without the task id", () => {
    const script = wrapCommandInTaskScope(TASK, "docker ps", { dockerProxy: true, os: "linux" })
    expect(script).toContain("proxy_unit='opencode-task-tsk-abc123-proxy.service'")
    expect(script).toContain("slice_unit='opencode-task-tsk-abc123.slice'")
    expect(script).toContain('--unit="$proxy_unit" --slice="$slice_unit"')
    expect(script).toContain("-E 'OPENCODE_DOCKER_PROXY_TASK=tsk_abc123'")
    expect(script).toContain("env -u OPENCODE_TASK_ID")
    expect(script).toContain('systemctl --user stop "$proxy_unit"')
    expect(script).toContain('systemctl --user show -p MainPID --value "$proxy_unit"')
    // A socket file with no live owner must not skip the proxy boot.
    expect(script).toContain('[ ! -S "$sock" ] || [ ! -f "$pidf" ] || ! kill -0')
  })

  test("liveness prunes the proxy cgroup and skips proxy processes", () => {
    const script = buildCgroupAliveScript(TASK)
    expect(script).toContain('-path "$proxy_dir" -prune')
    expect(script).toContain("opencode-task-tsk-abc123-proxy.service")
    expect(script).toContain("-name cgroup.procs")
    expect(script).toContain("opencode-docker-proxy")
    expect(script).not.toContain("cgroup.events")
  })

  test("cleanup stops the proxy unit and matches its env tag; the unlabelled sweep is opt-in", () => {
    const base = buildCgroupCleanupScript(TASK)
    expect(base).toContain("systemctl --user stop 'opencode-task-tsk-abc123-proxy.service'")
    expect(base).toContain("OPENCODE_DOCKER_PROXY_TASK=tsk_abc123")
    expect(base).not.toContain("opencode.keep")

    const sweep = buildCgroupCleanupScript(TASK, { sweepUnlabelled: true })
    expect(sweep).toContain("opencode.keep")
    expect(sweep).toContain("docker ps -a --format")
    expect(sweep).toContain('$2 == "" && $3 != "true"')
    expect(sweep).toContain("org.testcontainers=true")
  })

  test("the idle sweep stops proxy units, reclaims unlabelled leftovers and kills stray proxies", () => {
    const script = buildIdleBoxSweepScript()
    expect(script).toContain("'opencode-task-*-proxy.service'")
    expect(script).toContain("opencode.keep")
    expect(script).toContain("OPENCODE_DOCKER_PROXY_TASK=")
    expect(script).toContain("org.testcontainers=true")
  })
})

describe("docker proxy", () => {
  test(
    "rewrites create bodies and pipes other requests through",
    async () => {
      mkdirSync(TMP, { recursive: true })
      const dir = join(TMP, `cgroup-${process.pid}-${Math.random().toString(36).slice(2)}`)
      mkdirSync(dir, { recursive: true })
      const upstreamSock = join(dir, "upstream.sock")
      const listenSock = join(dir, "proxy.sock")
      const proxyFile = join(dir, "proxy.js")
      writeFileSync(proxyFile, DOCKER_PROXY_JS)

      const upstream = startUpstream(upstreamSock)
      let child: ReturnType<typeof Bun.spawn> | null = null
      try {
        await new Promise<void>((resolve) => upstream.server.listen(upstreamSock, resolve))
        child = Bun.spawn(["bun", proxyFile, listenSock, TASK, upstreamSock], {
          stdout: "ignore",
          stderr: "pipe",
        })
        await waitForSocket(listenSock)
        expect(statSync(listenSock).mode & 0o777).toBe(0o600)

        const createBody = JSON.stringify({ Image: "alpine" })
        const create = await call(
          listenSock,
          "POST /v1.45/containers/create HTTP/1.1\r\n" +
            "Host: docker\r\n" +
            "Content-Type: application/json\r\n" +
            "Content-Length: " +
            Buffer.byteLength(createBody) +
            "\r\nConnection: close\r\n\r\n" +
            createBody,
        )
        expect(create).toContain("200 OK")
        expect(upstream.requests).toHaveLength(1)
        const rewritten = upstream.requests[0]!
        expect(rewritten.head).toContain("POST /v1.45/containers/create HTTP/1.1")
        const parsed = JSON.parse(rewritten.body)
        expect(parsed.Image).toBe("alpine")
        expect(parsed.Labels).toEqual({ "opencode.task": TASK })
        const headerLength = Number(/content-length:\s*(\d+)/i.exec(rewritten.head)?.[1])
        expect(headerLength).toBe(Buffer.byteLength(rewritten.body))

        const ping = await call(listenSock, "GET /_ping HTTP/1.1\r\nHost: docker\r\nConnection: close\r\n\r\n")
        expect(ping).toContain("200 OK")
        expect(ping).toContain("OK")
        expect(upstream.requests).toHaveLength(2)
        expect(upstream.requests[1]!.head).toContain("GET /_ping HTTP/1.1")
      } finally {
        if (child) child.kill()
        for (const socket of upstream.sockets) socket.destroy()
        await new Promise<void>((resolve) => upstream.server.close(() => resolve()))
        rmSync(dir, { recursive: true, force: true })
      }
    },
    20000,
  )
})