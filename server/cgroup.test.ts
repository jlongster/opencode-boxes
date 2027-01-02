import { afterAll, beforeAll, describe, expect, test } from "bun:test"
import { spawnSync } from "node:child_process"
import { chmodSync, existsSync, mkdirSync, readFileSync, rmSync, statSync, symlinkSync, writeFileSync } from "node:fs"
import net from "node:net"
import { join } from "node:path"
import {
  DOCKER_PROXY_JS,
  MIN_TASK_MEMORY_MAX_BYTES,
  TASK_MEMORY_HIGH_RATIO,
  assertSafeTaskId,
  buildCgroupAliveScript,
  buildCgroupCleanupScript,
  buildIdleBoxSweepScript,
  buildTaskSliceMemoryScript,
  taskProxySocketName,
  taskProxyUnitName,
  taskSliceName,
  wrapCommandInTaskScope,
} from "./cgroup.ts"
import { DEFAULT_RAM_RESERVE_RATIO, MIN_RAM_RESERVE_BYTES } from "./types.ts"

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
      expect(() => buildTaskSliceMemoryScript(bad)).toThrow()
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
      buildTaskSliceMemoryScript(TASK),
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
    for (const os of ["darwin", "macos"]) {
      const script = wrapCommandInTaskScope(TASK, "make test", { os })
      expect(script).not.toContain("systemd-run")
      expect(script).not.toContain("set-property")
      expect(script).not.toContain("MemoryHigh")
      expect(script).not.toContain("MemoryMax")
      expect(script).toContain("export OPENCODE_TASK_ID='tsk_abc123'")
      expect(script).toContain("make test")
    }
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

const MIB = 1024 * 1024
const GIB = 1024 * MIB
const SLICE = taskSliceName(TASK)
const DEFAULT_MGR_CG = "/user.slice/user-1000.slice/user@1000.service"
const DEFAULT_SLICE_CG = `${DEFAULT_MGR_CG}/opencode.slice/opencode-task.slice/opencode-task-tsk.slice/${SLICE}`

interface MemoryFixtureOptions {
  meminfo?: string | null
  cgroupV2?: boolean
  mgrCg?: string
  mgrFallbackCg?: string
  mgrControllers?: string | null
  sliceCg?: string
  curMemoryMax?: string
  /** Map of cgroup-relative file path (e.g. "/user.slice/memory.max") to file content. */
  files?: Record<string, string>
  failStart?: boolean
  failSetProperty?: boolean
  omitSystemctl?: boolean
  omitAwk?: boolean
  shell?: string
  strictShell?: boolean
  env?: Record<string, string>
}

function makeTempDir(prefix: string): string {
  mkdirSync(TMP, { recursive: true })
  const dir = join(TMP, `${prefix}-${process.pid}-${Math.random().toString(36).slice(2, 8)}`)
  mkdirSync(dir, { recursive: true })
  return dir
}

// Reuse stub executables across fixture calls so tests stay fast and hermetic.
let stubRoot = ""
let stubBinDir = ""
let noSystemctlBinDir = ""
let noAwkBinDir = ""

function fakeSystemctlEnv(logFile: string, opts: MemoryFixtureOptions = {}): Record<string, string> {
  return {
    FAKE_SYSCTL_LOG: logFile,
    FAKE_SYSCTL_SLICE: SLICE,
    FAKE_SYSCTL_MGR_CG: opts.mgrCg ?? DEFAULT_MGR_CG,
    FAKE_SYSCTL_MGR_FALLBACK_CG: opts.mgrFallbackCg ?? "",
    FAKE_SYSCTL_SLICE_CG: opts.sliceCg ?? DEFAULT_SLICE_CG,
    FAKE_SYSCTL_CUR_MAX: opts.curMemoryMax ?? "infinity",
    FAKE_SYSCTL_FAIL_START: opts.failStart ? "1" : "",
    FAKE_SYSCTL_FAIL_SET: opts.failSetProperty ? "1" : "",
  }
}

function initStubBins(): void {
  stubRoot = makeTempDir("cgbin")
  stubBinDir = join(stubRoot, "bin")
  noSystemctlBinDir = join(stubRoot, "no-systemctl")
  noAwkBinDir = join(stubRoot, "no-awk")
  mkdirSync(stubBinDir, { recursive: true })
  mkdirSync(noSystemctlBinDir, { recursive: true })
  mkdirSync(noAwkBinDir, { recursive: true })

  const systemctl = join(stubBinDir, "systemctl")
  writeFileSync(
    systemctl,
    [
      "#!/bin/sh",
      '[ -n "${FAKE_SYSCTL_LOG:-}" ] && printf \'%s\\n\' "$*" >> "$FAKE_SYSCTL_LOG"',
      'if [ "$1" = "--user" ]; then shift; fi',
      'cmd="$1"; shift',
      'case "$cmd" in',
      "  show)",
      '    case "$*" in',
      '      "-p ControlGroup --value -- -.slice") printf \'%s\\n\' "$FAKE_SYSCTL_MGR_CG" ;;',
      '      "-p ControlGroup --value") printf \'%s\\n\' "$FAKE_SYSCTL_MGR_FALLBACK_CG" ;;',
      '      "-p MemoryMax --value $FAKE_SYSCTL_SLICE") printf \'%s\\n\' "$FAKE_SYSCTL_CUR_MAX" ;;',
      '      "-p ControlGroup --value $FAKE_SYSCTL_SLICE") printf \'%s\\n\' "$FAKE_SYSCTL_SLICE_CG" ;;',
      "      *) exit 1 ;;",
      "    esac",
      "    ;;",
      "  start)",
      '    if [ -n "${FAKE_SYSCTL_FAIL_START:-}" ]; then echo "start failed" >&2; exit 1; fi',
      "    exit 0",
      "    ;;",
      "  set-property)",
      '    if [ -n "${FAKE_SYSCTL_FAIL_SET:-}" ]; then echo "set-property failed" >&2; exit 1; fi',
      "    exit 0",
      "    ;;",
      "  stop|reset-failed|list-units) exit 0 ;;",
      "  *) exit 1 ;;",
      "esac",
    ].join("\n"),
  )
  chmodSync(systemctl, 0o755)

  const systemdRun = join(stubBinDir, "systemd-run")
  writeFileSync(
    systemdRun,
    [
      "#!/bin/sh",
      '[ -n "${FAKE_SYSCTL_LOG:-}" ] && printf \'systemd-run %s\\n\' "$*" >> "$FAKE_SYSCTL_LOG"',
      'while [ "$#" -gt 0 ] && [ "$1" != "--" ]; do shift; done',
      "shift",
      'exec "$@"',
    ].join("\n"),
  )
  chmodSync(systemdRun, 0o755)

  const docker = join(stubBinDir, "docker")
  writeFileSync(docker, "#!/bin/sh\nexit 0\n")
  chmodSync(docker, 0o755)

  const awkPath = spawnSync("/bin/sh", ["-c", "command -v awk"], { encoding: "utf8" }).stdout.trim()
  if (awkPath) symlinkSync(awkPath, join(noSystemctlBinDir, "awk"))
  symlinkSync(systemctl, join(noAwkBinDir, "systemctl"))
}

function runMemoryFixture(opts: MemoryFixtureOptions = {}) {
  const dir = makeTempDir("cgm")
  const cgRoot = join(dir, "cgroup")
  const meminfoPath = join(dir, "meminfo")
  const logFile = join(dir, "systemctl.log")
  mkdirSync(cgRoot, { recursive: true })
  try {
    if (opts.cgroupV2 !== false) {
      writeFileSync(join(cgRoot, "cgroup.controllers"), "cpu memory io pids\n")
    }
    const mgrCg = opts.mgrCg ?? DEFAULT_MGR_CG
    const effectiveMgr = mgrCg || opts.mgrFallbackCg || ""
    if (effectiveMgr.startsWith("/") && !effectiveMgr.includes("..") && !effectiveMgr.includes("//")) {
      const mgrDir = join(cgRoot, effectiveMgr)
      mkdirSync(mgrDir, { recursive: true })
      if (opts.mgrControllers !== null) {
        writeFileSync(join(mgrDir, "cgroup.controllers"), (opts.mgrControllers ?? "cpu memory pids") + "\n")
      }
    }
    for (const [rel, content] of Object.entries(opts.files ?? {})) {
      const full = join(cgRoot, rel)
      mkdirSync(full.slice(0, full.lastIndexOf("/")), { recursive: true })
      writeFileSync(full, content)
    }
    if (opts.meminfo !== null) {
      writeFileSync(meminfoPath, opts.meminfo ?? `MemTotal:       ${16 * 1024 * 1024} kB\n`)
    }
    const body = buildTaskSliceMemoryScript(TASK, { meminfoPath, cgroupRoot: cgRoot })
    const script = opts.strictShell ? `set -eu\nIFS=:\n${body}\n` : body
    const shell = opts.shell ?? "/bin/sh"
    const basePath = opts.omitSystemctl
      ? noSystemctlBinDir
      : opts.omitAwk
        ? noAwkBinDir
        : `${stubBinDir}:/usr/bin:/bin`
    const result = spawnSync(shell, ["-c", script], {
      encoding: "utf8",
      env: { ...process.env, ...fakeSystemctlEnv(logFile, opts), PATH: basePath, ...opts.env },
    })
    const calls = existsSync(logFile)
      ? readFileSync(logFile, "utf8").trim().split("\n").filter(Boolean)
      : []
    const setProps = calls.filter((line) => line.startsWith("--user set-property "))
    let applied: { unit: string; high: number; max: number; raw: string } | null = null
    if (setProps.length > 0) {
      const raw = setProps[0]!
      const match = /^--user set-property --runtime (\S+) MemoryAccounting=yes MemoryHigh=(\d+) MemoryMax=(\d+)$/.exec(raw)
      if (match) {
        applied = { unit: match[1]!, high: Number(match[2]), max: Number(match[3]), raw }
      }
    }
    const fileSnapshots: Record<string, string> = {}
    for (const rel of Object.keys(opts.files ?? {})) {
      fileSnapshots[rel] = readFileSync(join(cgRoot, rel), "utf8")
    }
    return { status: result.status, stdout: result.stdout, stderr: result.stderr, calls, setProps, applied, fileSnapshots }
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
}

function hasShell(name: string): boolean {
  return spawnSync("sh", ["-c", `command -v ${name}`], { encoding: "utf8" }).status === 0
}

describe("task slice memory limits", () => {
  beforeAll(() => initStubBins())
  afterAll(() => {
    if (stubRoot) rmSync(stubRoot, { recursive: true, force: true })
  })

  test("reserves worker headroom across physical RAM sizes and aligns to whole MiB", () => {
    const cases: Array<{ kb: number; expectedMaxMib: number; expectedHighMib: number }> = [
      // Exact minimum usable ceiling: 2 GiB - 1.5 GiB = 512 MiB
      { kb: 2 * 1024 * 1024, expectedMaxMib: 512, expectedHighMib: 460 },
      // Below 10 GiB, the 1.5 GiB floor dominates 15%
      { kb: 4 * 1024 * 1024, expectedMaxMib: 2560, expectedHighMib: 2304 },
      { kb: 8 * 1024 * 1024, expectedMaxMib: 6656, expectedHighMib: 5990 },
      // Exact crossover: 15% of 10 GiB == 1.5 GiB
      { kb: 10 * 1024 * 1024, expectedMaxMib: 8704, expectedHighMib: 7833 },
      // Above 10 GiB, 15% rounded up to whole MiB dominates
      { kb: 16 * 1024 * 1024, expectedMaxMib: 13926, expectedHighMib: 12533 },
      { kb: 32 * 1024 * 1024, expectedMaxMib: 27852, expectedHighMib: 25066 },
      { kb: 64 * 1024 * 1024, expectedMaxMib: 55705, expectedHighMib: 50134 },
      // Unaligned MemTotal (16,000 MiB + 512 KiB): floored to 16,000 MiB, reserve 2,400 MiB
      { kb: 16_000 * 1024 + 512, expectedMaxMib: 13600, expectedHighMib: 12240 },
    ]
    for (const c of cases) {
      const res = runMemoryFixture({ meminfo: `MemTotal:   ${c.kb} kB\nMemAvailable: 100 kB\n` })
      expect(res.status).toBe(0)
      expect(res.stdout).toBe("")
      expect(res.stderr).toBe("")
      expect(res.setProps).toHaveLength(1)
      expect(res.applied).not.toBeNull()
      expect(res.applied!.unit).toBe(SLICE)
      expect(res.applied!.max).toBe(c.expectedMaxMib * MIB)
      expect(res.applied!.high).toBe(c.expectedHighMib * MIB)
      expect(res.applied!.max % MIB).toBe(0)
      expect(res.applied!.high % MIB).toBe(0)
      expect(res.applied!.max).toBeGreaterThanOrEqual(MIN_TASK_MEMORY_MAX_BYTES)
      expect(res.applied!.high).toBeLessThan(res.applied!.max)
      expect(res.applied!.high).toBe(Math.floor((c.expectedMaxMib * TASK_MEMORY_HIGH_RATIO)) * MIB)
      const totalBytes = c.kb * 1024
      const reserved = totalBytes - res.applied!.max
      expect(reserved).toBeGreaterThanOrEqual(MIN_RAM_RESERVE_BYTES)
      expect(reserved).toBeGreaterThanOrEqual(totalBytes * DEFAULT_RAM_RESERVE_RATIO)
    }
  })

  test("uses the tightest ancestor cgroup memory.max without modifying ancestors", () => {
    const files: Record<string, string> = {
      "/memory.max": "max\n",
      "/workloads.slice/memory.max": `${12 * GIB}\n`,
      "/workloads.slice/user@1000.service/memory.max": `  ${8 * GIB}\t`, // whitespace, no trailing newline
      "/workloads.slice/user@1000.service/opencode.slice/memory.max": `${10 * GIB}\n`,
      "/workloads.slice/user@1000.service/opencode.slice/opencode-task.slice/memory.max": `${6 * GIB}\n`,
      // The task slice's own memory.high must not be treated as an ancestor ceiling.
      [`/workloads.slice/user@1000.service/opencode.slice/opencode-task.slice/opencode-task-tsk.slice/${SLICE}/memory.max`]: "max\n",
      [`/workloads.slice/user@1000.service/opencode.slice/opencode-task.slice/opencode-task-tsk.slice/${SLICE}/memory.high`]: `${1 * GIB}\n`,
    }
    const res = runMemoryFixture({
      meminfo: `MemTotal: ${64 * 1024 * 1024} kB\n`,
      mgrCg: "/workloads.slice/user@1000.service",
      sliceCg: `/workloads.slice/user@1000.service/opencode.slice/opencode-task.slice/opencode-task-tsk.slice/${SLICE}`,
      files,
    })
    expect(res.status).toBe(0)
    expect(res.applied).toEqual({
      unit: SLICE,
      max: 4608 * MIB, // 6 GiB - 1.5 GiB
      high: 4147 * MIB, // floor(4608 * 0.9)
      raw: `--user set-property --runtime ${SLICE} MemoryAccounting=yes MemoryHigh=${4147 * MIB} MemoryMax=${4608 * MIB}`,
    })
    expect(res.fileSnapshots).toEqual(files)
    // Only the task slice is ever started or modified.
    for (const call of res.calls) {
      if (call.startsWith("--user start ") || call.startsWith("--user set-property ")) {
        expect(call).toContain(SLICE)
      }
    }
  })

  test("handles cgroup-namespaced root (mgr_cg = '/') and overcommitted or sentinel ceilings", () => {
    const namespaced = runMemoryFixture({
      meminfo: `MemTotal: ${64 * 1024 * 1024} kB\n`,
      mgrCg: "/",
      sliceCg: `/opencode.slice/opencode-task.slice/${SLICE}`,
      files: { "/memory.max": `${4 * GIB}\n` },
    })
    expect(namespaced.applied?.max).toBe(2560 * MIB)
    expect(namespaced.applied?.high).toBe(2304 * MIB)

    const overcommitted = runMemoryFixture({
      meminfo: `MemTotal: ${8 * 1024 * 1024} kB\n`,
      files: {
        "/user.slice/memory.max": `${32 * GIB}\n`,
        "/user.slice/user-1000.slice/memory.max": "9223372036854771712\n",
        [`${DEFAULT_MGR_CG}/memory.max`]: "18446744073709551615\n",
        [`${DEFAULT_MGR_CG}/opencode.slice/memory.max`]: "1125899906842624\n",
        [`${DEFAULT_MGR_CG}/opencode.slice/opencode-task.slice/memory.max`]: "9".repeat(40) + "\n",
      },
    })
    expect(overcommitted.applied?.max).toBe(6656 * MIB)
    expect(overcommitted.applied?.high).toBe(5990 * MIB)
  })

  test("uses finite ancestor memory.max when /proc/meminfo is missing or malformed", () => {
    for (const meminfo of [null, "", "MemTotal: bogus kB\n", "MemTotal: 0 kB\n", "MemTotal: 16384 MB\n"]) {
      const res = runMemoryFixture({
        meminfo,
        files: { [`${DEFAULT_MGR_CG}/memory.max`]: `${8 * GIB}\n` },
      })
      expect(res.applied?.max).toBe(6656 * MIB)
      expect(res.applied?.high).toBe(5990 * MIB)
    }
  })

  test("falls back to manager ControlGroup when -.slice or task slice ControlGroup is missing", () => {
    const res = runMemoryFixture({
      meminfo: `MemTotal: ${16 * 1024 * 1024} kB\n`,
      mgrCg: "",
      mgrFallbackCg: DEFAULT_MGR_CG,
      sliceCg: "/unrelated.slice/" + SLICE,
      files: {
        [`${DEFAULT_MGR_CG}/memory.max`]: `${8 * GIB}\n`,
        "/unrelated.slice/memory.max": `${4 * GIB}\n`,
      },
    })
    expect(res.applied?.max).toBe(6656 * MIB)
    expect(res.applied?.high).toBe(5990 * MIB)
  })

  test("caps MemoryHigh below ancestor memory.high with headroom while keeping MemoryMax and a safe floor", () => {
    const tighter = runMemoryFixture({
      meminfo: `MemTotal: ${16 * 1024 * 1024} kB\n`,
      files: { [`${DEFAULT_MGR_CG}/memory.high`]: `${10 * GIB}\n` },
    })
    expect(tighter.applied?.max).toBe(13926 * MIB)
    expect(tighter.applied?.high).toBe(8704 * MIB) // 10 GiB - 1.5 GiB

    const looser = runMemoryFixture({
      meminfo: `MemTotal: ${16 * 1024 * 1024} kB\n`,
      files: { [`${DEFAULT_MGR_CG}/memory.high`]: `${20 * GIB}\n` },
    })
    expect(looser.applied?.max).toBe(13926 * MIB)
    expect(looser.applied?.high).toBe(12533 * MIB)

    for (const tiny of [`${1 * GIB}\n`, "0\n"]) {
      const clamped = runMemoryFixture({
        meminfo: `MemTotal: ${16 * 1024 * 1024} kB\n`,
        files: { [`${DEFAULT_MGR_CG}/memory.high`]: tiny },
      })
      expect(clamped.applied?.max).toBe(13926 * MIB)
      expect(clamped.applied?.high).toBe(460 * MIB)
    }
  })

  test("is idempotent and never overwrites an existing limit or drops below live memory.current", () => {
    for (const existing of [String(4 * GIB), "0"]) {
      const res = runMemoryFixture({ curMemoryMax: existing })
      expect(res.status).toBe(0)
      expect(res.setProps).toHaveLength(0)
      expect(res.calls.some((c) => c.startsWith("--user start "))).toBe(false)
    }

    for (const unset of ["", "infinity", "[not set]", "18446744073709551615"]) {
      const res = runMemoryFixture({ curMemoryMax: unset })
      expect(res.applied?.max).toBe(13926 * MIB)
    }

    const directCgroupLimit = runMemoryFixture({
      files: { [`${DEFAULT_SLICE_CG}/memory.max`]: `${4 * GIB}\n` },
    })
    expect(directCgroupLimit.setProps).toHaveLength(0)

    const alreadyAbove = runMemoryFixture({
      files: { [`${DEFAULT_SLICE_CG}/memory.current`]: `${13926 * MIB}\n` },
    })
    expect(alreadyAbove.setProps).toHaveLength(0)

    const stillBelow = runMemoryFixture({
      files: { [`${DEFAULT_SLICE_CG}/memory.current`]: `${13925 * MIB}\n` },
    })
    expect(stillBelow.applied?.max).toBe(13926 * MIB)
  })

  test("safely skips limits on unsupported hosts, tight ceilings, bad inputs and systemctl errors", () => {
    const scenarios: MemoryFixtureOptions[] = [
      // Too small to leave 512 MiB after 1.5 GiB reserve
      { meminfo: `MemTotal: ${1 * 1024 * 1024} kB\n` },
      { meminfo: `MemTotal: ${1536 * 1024} kB\n` },
      { meminfo: `MemTotal: ${2047 * 1024} kB\n` },
      { meminfo: `MemTotal: ${2 * 1024 * 1024 - 1} kB\n` },
      // Ancestor memory.max of 0
      { files: { [`${DEFAULT_MGR_CG}/memory.max`]: "0\n" } },
      // cgroup v1 (no unified cgroup.controllers)
      { cgroupV2: false },
      // memory controller not delegated
      { mgrControllers: "cpu pids" },
      { mgrControllers: "cpu pids memory_extra" },
      { mgrControllers: null },
      // No valid ceiling at all (or only unlimited sentinels)
      { meminfo: null },
      { meminfo: "MemTotal: 0 kB\n" },
      { meminfo: "MemTotal: 16384 MB\n" },
      { meminfo: null, files: { [`${DEFAULT_MGR_CG}/memory.max`]: "9223372036854771712\n" } },
      // Invalid / traversal ControlGroup values
      { mgrCg: "" },
      { mgrCg: "relative/path" },
      { mgrCg: "/user.slice/../etc" },
      { mgrCg: "/user.slice/.." },
      { mgrCg: "//user.slice" },
      // Missing tools or failing systemctl
      { omitSystemctl: true },
      { omitAwk: true },
      { failStart: true },
      { failSetProperty: true },
    ]
    for (const scenario of scenarios) {
      const res = runMemoryFixture(scenario)
      expect(res.status).toBe(0)
      expect(res.stdout).toBe("")
      expect(res.stderr).toBe("")
      if (!scenario.failSetProperty) expect(res.setProps).toHaveLength(0)
    }
  })

  test("works under set -eu, custom IFS, non-C locale, and available POSIX/POSIX-like shells", () => {
    const shells = ["sh", "dash", "bash", "zsh"].filter(hasShell)
    const locales = spawnSync("locale", ["-a"], { encoding: "utf8" }).stdout?.split(/\r?\n/) ?? []
    const locale = locales.find((l) => /^de_DE\.utf-?8$/i.test(l)) ?? "C"
    for (const shell of shells) {
      const res = runMemoryFixture({
        shell,
        strictShell: true,
        meminfo: `MemTotal: ${16 * 1024 * 1024} kB\n`,
        files: { [`${DEFAULT_MGR_CG}/memory.max`]: `${8 * GIB}\n` },
        env: { LC_ALL: locale, LC_NUMERIC: locale },
      })
      expect(res.status).toBe(0)
      expect(res.stdout).toBe("")
      expect(res.stderr).toBe("")
      expect(res.applied?.max).toBe(6656 * MIB)
      expect(res.applied?.high).toBe(5990 * MIB)
    }
  })

  test("wrapCommandInTaskScope applies limits before dockerProxy and runs the command once even on fallback", async () => {
    const withProxy = wrapCommandInTaskScope(TASK, "docker ps", { dockerProxy: true, os: "linux" })
    const setPropAt = withProxy.indexOf("set-property --runtime")
    const proxyRunAt = withProxy.indexOf('--unit="$proxy_unit"')
    const scopeRunAt = withProxy.indexOf("systemd-run --user --quiet --scope --slice=")
    expect(setPropAt).toBeGreaterThan(0)
    expect(setPropAt).toBeLessThan(proxyRunAt)
    expect(proxyRunAt).toBeLessThan(scopeRunAt)

    for (const mode of ["ok", "fail-set-property", "no-bus"] as const) {
      const dir = makeTempDir("cgw")
      const cgRoot = join(dir, "cgroup")
      const runDir = join(dir, "run")
      const meminfoPath = join(dir, "meminfo")
      const logFile = join(dir, "events.log")
      const busSock = join(runDir, "bus")
      mkdirSync(join(cgRoot, DEFAULT_MGR_CG), { recursive: true })
      mkdirSync(runDir, { recursive: true })
      writeFileSync(join(cgRoot, "cgroup.controllers"), "cpu memory pids\n")
      writeFileSync(join(cgRoot, DEFAULT_MGR_CG, "cgroup.controllers"), "cpu memory pids\n")
      writeFileSync(meminfoPath, `MemTotal: ${8 * 1024 * 1024} kB\n`)

      const busServer = mode === "no-bus" ? null : net.createServer()
      try {
        if (busServer) {
          await new Promise<void>((resolve) => busServer.listen(busSock, resolve))
        }
        const countFile = join(dir, "runs")
        const leakFile = join(dir, "leak")
        const cmd = `printf x >> '${countFile}'; printf '{"ok":true}\\n'; exit 7`
        const wrapped = wrapCommandInTaskScope(TASK, cmd, { os: "linux" })
          .replaceAll("/run/user/$(id -u)", runDir)
          .replaceAll("/sys/fs/cgroup", cgRoot)
          .replaceAll("/proc/meminfo", meminfoPath)
        const driver = [
          "set -eu",
          `trap 'printf "%s:%s" "\${oc_slice-unset}" "\${oc_mem_max-unset}" > "${leakFile}"' EXIT`,
          wrapped,
        ].join("\n")
        const result = spawnSync("/bin/sh", ["-c", driver], {
          encoding: "utf8",
          env: {
            ...process.env,
            ...fakeSystemctlEnv(logFile, { failSetProperty: mode === "fail-set-property" }),
            PATH: `${stubBinDir}:/usr/bin:/bin`,
          },
        })
        expect(result.status).toBe(7)
        expect(result.stdout).toBe('{"ok":true}\n')
        expect(result.stderr).toBe("")
        expect(readFileSync(countFile, "utf8")).toBe("x")
        expect(readFileSync(leakFile, "utf8")).toBe("unset:unset")

        const events = existsSync(logFile)
          ? readFileSync(logFile, "utf8").trim().split("\n").filter(Boolean)
          : []
        if (mode === "no-bus") {
          expect(events).toEqual([])
        } else {
          const setIdx = events.findIndex((e) => e.startsWith("--user set-property --runtime " + SLICE))
          const runIdx = events.findIndex((e) => e.startsWith("systemd-run --user --quiet --scope --slice=" + SLICE))
          expect(setIdx).toBeGreaterThanOrEqual(0)
          expect(runIdx).toBeGreaterThan(setIdx)
        }
      } finally {
        if (busServer) await new Promise<void>((resolve) => busServer.close(() => resolve()))
        rmSync(dir, { recursive: true, force: true })
      }
    }
  })

  test("cleanup and idle sweep remove only task slice runtime memory drop-ins", () => {
    const dir = makeTempDir("cgc")
    const runDir = join(dir, "run")
    const procDir = join(dir, "proc")
    const ctrlRoot = join(runDir, "systemd", "user.control")
    const taskDir = join(ctrlRoot, `${SLICE}.d`)
    const otherTaskDir = join(ctrlRoot, "opencode-task-tsk-other.slice.d")
    const parentDir = join(ctrlRoot, "opencode-task.slice.d")
    mkdirSync(procDir, { recursive: true })
    mkdirSync(taskDir, { recursive: true })
    mkdirSync(otherTaskDir, { recursive: true })
    mkdirSync(parentDir, { recursive: true })
    try {
      const seed = (target: string) => {
        writeFileSync(join(target, "50-MemoryAccounting.conf"), "[Slice]\nMemoryAccounting=yes\n")
        writeFileSync(join(target, "50-MemoryHigh.conf"), "[Slice]\nMemoryHigh=1\n")
        writeFileSync(join(target, "50-MemoryMax.conf"), "[Slice]\nMemoryMax=2\n")
      }
      seed(taskDir)
      seed(otherTaskDir)
      seed(parentDir)
      writeFileSync(join(otherTaskDir, "50-CPUWeight.conf"), "[Slice]\nCPUWeight=50\n")

      const env = { ...process.env, FAKE_SYSCTL_LOG: "", PATH: `${stubBinDir}:/usr/bin:/bin` }
      const cleanup = buildCgroupCleanupScript(TASK)
        .replaceAll("/run/user/$(id -u)", runDir)
        .replaceAll("/proc/", `${procDir}/`)
      const cleanRes = spawnSync("/bin/sh", ["-c", cleanup], { encoding: "utf8", env })
      expect(cleanRes.status).toBe(0)
      expect(cleanRes.stdout).toContain("CLEANED=1")
      expect(existsSync(taskDir)).toBe(false)
      expect(existsSync(join(otherTaskDir, "50-MemoryMax.conf"))).toBe(true)
      expect(existsSync(join(parentDir, "50-MemoryMax.conf"))).toBe(true)

      const sweep = buildIdleBoxSweepScript()
        .replaceAll("/run/user/$(id -u)", runDir)
        .replaceAll("/proc/", `${procDir}/`)
      const sweepRes = spawnSync("/bin/sh", ["-c", sweep], { encoding: "utf8", env })
      expect(sweepRes.status).toBe(0)
      expect(sweepRes.stdout).toContain("SWEEP=ok")
      expect(existsSync(join(otherTaskDir, "50-MemoryAccounting.conf"))).toBe(false)
      expect(existsSync(join(otherTaskDir, "50-MemoryHigh.conf"))).toBe(false)
      expect(existsSync(join(otherTaskDir, "50-MemoryMax.conf"))).toBe(false)
      // Unrelated runtime drop-ins and parent slice drop-ins are preserved.
      expect(existsSync(join(otherTaskDir, "50-CPUWeight.conf"))).toBe(true)
      expect(existsSync(join(parentDir, "50-MemoryMax.conf"))).toBe(true)
    } finally {
      rmSync(dir, { recursive: true, force: true })
    }
  })
})