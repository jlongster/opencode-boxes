/** Transport layer: run read-only probes on this box, paired OpenCode machines, or SSH boxes. */

import { createHash } from "node:crypto"
import { mkdirSync } from "node:fs"
import { homedir } from "node:os"
import { join } from "node:path"

import type { BoxRow } from "./types.ts"

export interface PairedMachineInfo {
  id: string
  status: {
    type: "online" | "offline" | "unpaired" | "incompatible"
    os?: string
    arch?: string
    version?: string
    connection?: { type: string; route?: { path?: string; rtt?: number } }
  }
}

export interface ServerInfo {
  hostname: string
  version?: string
}

interface ServerConnection {
  baseUrl: string
  authHeader?: string
}

interface Discovery {
  discover(): Promise<ServerConnection>
  invalidate(): void
}

/** A shell started on a paired machine. */
export interface ShellHandleInfo {
  id: string
  status: string
  pid?: number
}

/** The current state of a shell on a paired machine. */
export interface ShellStatusInfo {
  status: "running" | "exited" | "failed" | "missing"
  exitCode: number | null
  pid?: number
}

/** One page of a shell's output. */
export interface ShellOutputPage {
  output: string
  cursor: number
  size: number
}

export interface BoxTransportRunner {
  getServerInfo(): Promise<ServerInfo | null>
  /** The session's parent session id, when the server reports one. */
  getSessionParent?(sessionId: string): Promise<string | null>
  /** The session's title, when the server reports one. */
  getSessionTitle?(sessionId: string): Promise<string | null>
  listPairedMachines(): Promise<PairedMachineInfo[]>
  runOnBox(
    box: Pick<BoxRow, "key" | "transport" | "address">,
    script: string,
    opts?: { timeoutMs?: number; signal?: AbortSignal },
  ): Promise<string>

  // Shell lifecycle, for callers that need to manage a long-running command
  // themselves. Optional so probe-only transports can omit them.
  startShell?(
    boxKey: string,
    command: string,
    workdir: string,
    opts?: { signal?: AbortSignal },
  ): Promise<ShellHandleInfo>
  getShell?(shellId: string): Promise<ShellStatusInfo>
  readShellOutput?(
    shellId: string,
    opts?: { cursor?: number; limit?: number },
  ): Promise<ShellOutputPage>
  deleteShell?(shellId: string): Promise<void>
}

export const OLD_SERVER_ERROR = "This server can't run commands on machines yet."

const DEFAULT_SERVER_URL = "http://127.0.0.1:49374"
const DEFAULT_TIMEOUT_MS = 15_000
const SERVICE_STATUS_TIMEOUT_MS = 2_000
const SHELL_POLL_MS = 120
const MAX_OUTPUT_PAGES = 32
/** How much output to read back when reporting a failed command. */
const FAILURE_SNIPPET_BYTES = 2_000
const DELETE_TIMEOUT_MS = 2_000
/** macOS caps ControlPath near 104 bytes; keep our sockets comfortably below that. */
const MAX_CONTROL_PATH_BYTES = 86
const DEFAULT_SSH_CONTROL_DIR = "/tmp/opencode/ssh-cm"

/* -------------------------------------------------------------------------- */
/* Local server discovery                                                     */
/* -------------------------------------------------------------------------- */

/**
 * Resolve the loopback OpenCode server URL and its Basic auth header.
 * The password is read from the environment or the state file and never logged.
 */
export async function discoverLocalServer(
  overrideUrl?: string,
): Promise<{ baseUrl: string; authHeader?: string }> {
  const baseUrl = await resolveBaseUrl(overrideUrl)
  const password = await readServerPassword()
  if (!password) return { baseUrl }
  return {
    baseUrl,
    authHeader: "Basic " + Buffer.from("opencode:" + password).toString("base64"),
  }
}

async function readServiceJson(): Promise<{ url?: string; password?: string } | null> {
  try {
    const raw = await Bun.file(
      join(homedir(), ".local", "state", "opencode", "service.json"),
    ).json()
    if (!raw || typeof raw !== "object") return null
    const obj = raw as Record<string, unknown>
    return {
      url: typeof obj.url === "string" ? parseServerUrl(obj.url) ?? undefined : undefined,
      password: typeof obj.password === "string" && obj.password.trim() ? obj.password.trim() : undefined,
    }
  } catch {
    return null
  }
}

async function resolveBaseUrl(override?: string): Promise<string> {
  const explicit = override?.trim()
  if (explicit) return stripTrailingSlash(explicit)

  const fromEnv = process.env.OPENCODE_SERVER_URL?.trim()
  if (fromEnv) return stripTrailingSlash(fromEnv)

  const svc = await readServiceJson()
  if (svc?.url) return stripTrailingSlash(svc.url)

  const fromService = await queryServiceUrl()
  if (fromService) return fromService

  return DEFAULT_SERVER_URL
}

async function queryServiceUrl(): Promise<string | null> {
  try {
    const result = await runProcess(["opencode", "service", "status"], {
      timeoutMs: SERVICE_STATUS_TIMEOUT_MS,
    })
    if (result.code !== 0) return null
    // Some builds write status to stderr; accept either.
    return parseServerUrl(result.stdout) ?? parseServerUrl(result.stderr)
  } catch {
    return null
  }
}

function parseServerUrl(text: string): string | null {
  const match = text.match(/(https?):\/\/([^\s/:"'<>]+):(\d+)/)
  if (!match) return null
  const scheme = match[1]
  const port = match[3]
  const host = match[2] === "0.0.0.0" ? "127.0.0.1" : match[2]
  return scheme + "://" + host + ":" + port
}

async function readServerPassword(): Promise<string | null> {
  const fromEnv = process.env.OPENCODE_SERVER_PASSWORD
  if (fromEnv && fromEnv.trim()) return fromEnv.trim()

  const svc = await readServiceJson()
  if (svc?.password) return svc.password

  try {
    const password = await Bun.file(
      join(homedir(), ".local", "state", "opencode", "password"),
    ).text()
    const trimmed = password.trim()
    return trimmed.length > 0 ? trimmed : null
  } catch {
    // Missing or unreadable password file simply means no auth.
    return null
  }
}

function stripTrailingSlash(url: string): string {
  return url.replace(/\/+$/, "")
}

/* -------------------------------------------------------------------------- */
/* Default transport                                                          */
/* -------------------------------------------------------------------------- */

export function createDefaultTransport(
  opts: {
    serverUrl?: string
    authHeader?: string
    fetchImpl?: typeof fetch
    sshControlDir?: string
  } = {},
): BoxTransportRunner {
  const fetchImpl = opts.fetchImpl ?? fetch
  const sshControlDir = opts.sshControlDir ?? DEFAULT_SSH_CONTROL_DIR

  // Discovery is lazy so local-only callers never touch the OpenCode server.
  let discovered: Promise<ServerConnection> | null = null
  const discover = (): Promise<ServerConnection> => {
    discovered ??= discoverLocalServer(opts.serverUrl).then((result) => ({
      baseUrl: result.baseUrl,
      authHeader: opts.authHeader ?? result.authHeader,
    }))
    return discovered
  }
  /**
   * Session metadata is immutable once a session exists, so parent and title
   * share one `GET /api/session/:id` lookup. Bounded so a long-lived server
   * cannot grow it without limit.
   */
  const sessionCache = new Map<string, { parentID: string | null; title: string | null }>()
  const SESSION_CACHE_MAX = 1_000

  async function loadSessionMeta(sessionId: string): Promise<{ parentID: string | null; title: string | null }> {
    const cached = sessionCache.get(sessionId)
    if (cached) return cached
    let meta: { parentID: string | null; title: string | null } = { parentID: null, title: null }
    try {
      const res = await apiFetch(
        discovery,
        fetchImpl,
        "/api/session/" + encodeURIComponent(sessionId),
        { method: "GET" },
      )
      if (res.ok && res.status !== 404) {
        const body = res.json as { data?: unknown } | undefined
        const d = (body?.data ?? body) as Record<string, unknown> | undefined
        meta = {
          parentID: typeof d?.parentID === "string" && d.parentID ? d.parentID : null,
          title: typeof d?.title === "string" && d.title.trim() ? d.title.trim() : null,
        }
      }
    } catch {
      return meta
    }
    if (sessionCache.size >= SESSION_CACHE_MAX) {
      const oldest = sessionCache.keys().next().value
      if (oldest !== undefined) sessionCache.delete(oldest)
    }
    sessionCache.set(sessionId, meta)
    return meta
  }

  // A cached URL/auth goes stale when the server restarts or its password
  // rotates; dropping it lets the next request re-read service.json.
  const discovery: Discovery = {
    discover,
    invalidate() {
      discovered = null
    },
  }

  return {
    async getServerInfo(): Promise<ServerInfo | null> {
      try {
        const res = await requestWithDiscovery(discovery, fetchImpl, "/api/info", {
          method: "GET",
        })
        if (!res.ok) return null
        const info = payloadOf(res.json) as { hostname?: unknown; version?: unknown } | undefined
        if (!info || typeof info.hostname !== "string" || info.hostname.length === 0) return null
        const result: ServerInfo = { hostname: info.hostname }
        if (typeof info.version === "string") result.version = info.version
        return result
      } catch {
        return null
      }
    },

    async getSessionParent(sessionId: string): Promise<string | null> {
      return (await loadSessionMeta(sessionId)).parentID
    },

    async getSessionTitle(sessionId: string): Promise<string | null> {
      return (await loadSessionMeta(sessionId)).title
    },

    async listPairedMachines(): Promise<PairedMachineInfo[]> {
      try {
        let res = await requestWithDiscovery(
          discovery,
          fetchImpl,
          "/api/experimental/machine",
          { method: "GET" },
        )
        // Newer servers replaced the machine routes with the unified device list.
        const fromDevices = res.status === 404
        if (fromDevices) {
          res = await requestWithDiscovery(discovery, fetchImpl, "/api/experimental/device", {
            method: "GET",
          })
        }
        if (!res.ok) return []
        const listed = payloadOf(res.json)
        if (!Array.isArray(listed)) return []
        const machines: PairedMachineInfo[] = []
        for (const item of listed) {
          const machine = normalizeMachine(fromDevices ? deviceToMachine(item) : item)
          if (machine) machines.push(machine)
        }
        return machines
      } catch {
        return []
      }
    },

    async runOnBox(box, script, runOpts = {}): Promise<string> {
      const timeoutMs = runOpts.timeoutMs ?? DEFAULT_TIMEOUT_MS
      if (box.transport === "local") {
        return runLocal(script, timeoutMs, runOpts.signal)
      }

      const target = (box.address || box.key).trim()
      if (!target) throw new Error("Box " + box.key + " has no address")

      if (box.transport === "paired") {
        return runPaired(discovery, fetchImpl, target, script, timeoutMs, runOpts.signal)
      }

      return runSsh(target, script, timeoutMs, sshControlDir, runOpts.signal)
    },

    async startShell(boxKey, command, workdir, shellOpts = {}): Promise<ShellHandleInfo> {
      const res = await apiFetch(discovery, fetchImpl, "/api/shell", {
        method: "POST",
        body: JSON.stringify({
          command,
          cwd: boxKey + ":" + (workdir || "~"),
        }),
        signal: shellOpts.signal,
      })
      if (!res.ok) throw shellResponseError(res, "Failed to create shell")

      const payload = payloadOf(res.json) as
        | { id?: unknown; status?: unknown; pid?: unknown }
        | undefined
      if (!payload || typeof payload.id !== "string" || payload.id.length === 0) {
        throw new Error("Shell API returned no id")
      }
      const handle: ShellHandleInfo = {
        id: payload.id,
        status: typeof payload.status === "string" ? payload.status : "running",
      }
      if (typeof payload.pid === "number") handle.pid = payload.pid
      return handle
    },

    async getShell(shellId): Promise<ShellStatusInfo> {
      const res = await apiFetch(
        discovery,
        fetchImpl,
        "/api/shell/" + encodeURIComponent(shellId),
        { method: "GET" },
      )
      if (res.status === 404) return { status: "missing", exitCode: null }
      if (!res.ok) throw shellResponseError(res, "Failed to read shell status")
      const payload = payloadOf(res.json) as Record<string, unknown> | undefined
      return normalizeShellStatus(payload)
    },

    async readShellOutput(shellId, outputOpts = {}): Promise<ShellOutputPage> {
      const cursor = outputOpts.cursor ?? 0
      let query = "?cursor=" + cursor
      if (outputOpts.limit !== undefined) query += "&limit=" + outputOpts.limit
      const res = await apiFetch(
        discovery,
        fetchImpl,
        "/api/shell/" + encodeURIComponent(shellId) + "/output" + query,
        { method: "GET" },
      )
      if (!res.ok) throw shellResponseError(res, "Failed to read shell output")
      const payload = payloadOf(res.json) as
        | { output?: unknown; cursor?: unknown; size?: unknown }
        | undefined
      return {
        output: payload && typeof payload.output === "string" ? payload.output : "",
        cursor: payload && typeof payload.cursor === "number" ? payload.cursor : cursor,
        size: payload && typeof payload.size === "number" ? payload.size : 0,
      }
    },

    async deleteShell(shellId): Promise<void> {
      const connection = await discovery.discover()
      await deleteShellBestEffort(
        fetchImpl,
        connection.baseUrl,
        connection.authHeader,
        shellId,
      )
    },
  }
}

/* -------------------------------------------------------------------------- */
/* Local shell                                                                */
/* -------------------------------------------------------------------------- */

async function runLocal(script: string, timeoutMs: number, signal?: AbortSignal): Promise<string> {
  const result = await runProcess(["/bin/sh", "-c", script], { timeoutMs, signal })
  if (result.code !== 0 && result.stdout.length === 0) {
    throw new Error(lastLine(result.stderr) || "Command failed with exit code " + result.code)
  }
  return result.stdout
}

/* -------------------------------------------------------------------------- */
/* Paired machine via the OpenCode shell API                                  */
/* -------------------------------------------------------------------------- */

interface ShellStatusPayload {
  status?: unknown
  exit?: unknown
  exitCode?: unknown
  signal?: unknown
  killed?: unknown
  error?: unknown
}

async function runPaired(
  discovery: Discovery,
  fetchImpl: typeof fetch,
  target: string,
  script: string,
  timeoutMs: number,
  signal?: AbortSignal,
): Promise<string> {
  const clock = startClock(timeoutMs, signal)
  let shellId: string | null = null
  // Remember the connection that created the shell so cleanup targets it even
  // if a retry re-discovers a new URL or auth header mid-run.
  let shellConnection: ServerConnection | null = null

  const call = (method: string, path: string, body?: unknown) =>
    requestWithDiscovery(
      discovery,
      fetchImpl,
      path,
      {
        method,
        body: body === undefined ? undefined : JSON.stringify(body),
        signal: clock.signal,
      },
      // A POST may already have executed, so only retry it on an explicit 401.
      { retryOnNetwork: method !== "POST" },
    )

  try {
    const created = await call("POST", "/api/shell", {
      command: script,
      cwd: target + ":~",
    })
    if (!created.ok) {
      throw new Error(responseMessage(created, "Failed to create shell"))
    }

    const createdPayload = payloadOf(created.json) as
      | ({ id?: unknown } & ShellStatusPayload)
      | undefined
    if (createdPayload && typeof createdPayload.id === "string") {
      shellId = createdPayload.id
      shellConnection = created.connection
    }
    if (!shellId) throw new Error("Shell API returned no id")

    let status =
      createdPayload && typeof createdPayload.status === "string"
        ? createdPayload.status
        : "running"
    let exitCode: number | null = null
    let exitSignal: string | null = null
    let killed = false
    let shellError: string | null = null

    const absorb = (payload: ShellStatusPayload | undefined): void => {
      if (!payload) return
      // The OpenCode server reports `exit`; older builds used `exitCode`.
      const nextExit =
        typeof payload.exit === "number"
          ? payload.exit
          : typeof payload.exitCode === "number"
            ? payload.exitCode
            : null
      if (nextExit !== null) exitCode = nextExit
      if (typeof payload.signal === "string" && payload.signal.length > 0) {
        exitSignal = payload.signal
      }
      if (payload.killed === true) killed = true
      if (typeof payload.error === "string" && payload.error.length > 0) {
        shellError = payload.error
      }
    }
    absorb(createdPayload)

    while (status === "running") {
      if (clock.didTimeOut()) {
        throw new Error("Command timed out after " + timeoutMs + "ms on " + target)
      }
      await delay(SHELL_POLL_MS, clock.signal)
      const info = await call("GET", "/api/shell/" + encodeURIComponent(shellId))
      if (!info.ok) throw new Error(responseMessage(info, "Failed to read shell status"))
      const payload = payloadOf(info.json) as ShellStatusPayload | undefined
      absorb(payload)
      // A missing status means the server considers the shell done.
      status = payload && typeof payload.status === "string" ? payload.status : "exited"
    }

    if (isShellFailure(status, exitCode, exitSignal, killed)) {
      let detail = shellError ?? ""
      if (!detail) {
        try {
          detail = await collectShellOutput(call, shellId, FAILURE_SNIPPET_BYTES)
        } catch {
          // Reporting the exit status matters more than the output snippet.
        }
      }
      throw new Error(
        shellFailureMessage(target, status, exitCode, exitSignal, killed, detail),
      )
    }

    return await collectShellOutput(call, shellId)
  } catch (err) {
    if (err instanceof Error && err.message.includes("failed to spawn")) {
      throw new Error(OLD_SERVER_ERROR)
    }
    if (clock.didTimeOut()) {
      throw new Error("Command timed out after " + timeoutMs + "ms on " + target)
    }
    if (signal?.aborted) throw new Error("Command aborted")
    throw err
  } finally {
    clock.dispose()
    // Always clean up the remote shell, even when polling or the command failed.
    if (shellId && shellConnection) {
      await deleteShellBestEffort(
        fetchImpl,
        shellConnection.baseUrl,
        shellConnection.authHeader,
        shellId,
      )
    }
  }
}

function isShellFailure(
  status: string,
  exitCode: number | null,
  signalName: string | null,
  killed: boolean,
): boolean {
  if (status === "failed" || status === "error") return true
  if (status === "killed" || status === "cancelled" || status === "canceled") return true
  if (status === "timeout" || status === "timedout" || status === "timed-out") return true
  if (killed || signalName) return true
  return exitCode !== null && exitCode !== 0
}

function shellFailureMessage(
  target: string,
  status: string,
  exitCode: number | null,
  signalName: string | null,
  killed: boolean,
  detail: string,
): string {
  const reasons: string[] = []
  if (exitCode !== null) reasons.push("exit code " + exitCode)
  if (signalName) reasons.push("signal " + signalName)
  if (killed && !signalName) reasons.push("killed")
  if (status !== "exited" && status !== "completed" && status !== "done") {
    reasons.push(status)
  }
  const summary = reasons.length > 0 ? reasons.join(", ") : status
  const snippet = lastLine(detail)
  return "Command failed on " + target + " (" + summary + ")" + (snippet ? ": " + snippet : "")
}

async function collectShellOutput(
  call: (method: string, path: string) => Promise<JsonResponse>,
  shellId: string,
  maxChars = Number.POSITIVE_INFINITY,
): Promise<string> {
  let output = ""
  let cursor = 0
  for (let page = 0; page < MAX_OUTPUT_PAGES; page++) {
    const res = await call(
      "GET",
      "/api/shell/" + encodeURIComponent(shellId) + "/output?cursor=" + cursor,
    )
    if (!res.ok) throw new Error(responseMessage(res, "Failed to read shell output"))

    const payload = payloadOf(res.json) as
      | { output?: unknown; cursor?: unknown; size?: unknown }
      | undefined
    if (!payload || typeof payload.output !== "string") break
    output += payload.output
    if (output.length >= maxChars) return output.slice(0, maxChars)

    const next = typeof payload.cursor === "number" ? payload.cursor : null
    const size = typeof payload.size === "number" ? payload.size : null
    if (next === null || next <= cursor || (size !== null && next >= size)) break
    cursor = next
  }
  return output
}

async function deleteShellBestEffort(
  fetchImpl: typeof fetch,
  baseUrl: string,
  authHeader: string | undefined,
  shellId: string,
): Promise<void> {
  const controller = new AbortController()
  const timer = setTimeout(() => controller.abort(), DELETE_TIMEOUT_MS)
  try {
    await fetchImpl(baseUrl + "/api/shell/" + encodeURIComponent(shellId), {
      method: "DELETE",
      headers: buildHeaders(authHeader, false),
      signal: controller.signal,
    })
  } catch {
    // Cleanup is best effort; the shell will also expire server-side.
  } finally {
    clearTimeout(timer)
  }
}

/* -------------------------------------------------------------------------- */
/* Task lifecycle scripts                                                     */
/* -------------------------------------------------------------------------- */

const TASK_ID_PATTERN = /^[a-zA-Z0-9_-]+$/

/** Reject ids that could break out of the single-quoted shell literal. */
function validateTaskId(taskId: string): string {
  if (typeof taskId !== "string" || !TASK_ID_PATTERN.test(taskId)) {
    throw new Error("Invalid task id: " + String(taskId))
  }
  return taskId
}

/**
 * POSIX sh that prints `ALIVE=1` when some other process on this Linux box has
 * `OPENCODE_TASK_ID=<taskId>` in its environment, and `ALIVE=0` otherwise.
 */
export function buildTaskAliveScript(taskId: string): string {
  const id = validateTaskId(taskId)
  return `if [ ! -d /proc ]; then
  printf 'ALIVE=0\\n'
  exit 0
fi
alive=0
for pid_dir in /proc/[0-9]*; do
  [ -r "$pid_dir/environ" ] || continue
  pid=\${pid_dir#/proc/}
  [ "$pid" = "$$" ] && continue
  if ( tr '\\000' '\\n' < "$pid_dir/environ" 2>/dev/null | grep -Fqx 'OPENCODE_TASK_ID=${id}' 2>/dev/null ) 2>/dev/null; then
    alive=1
    break
  fi
done
printf 'ALIVE=%s\\n' "$alive"`
}

/**
 * POSIX sh that terminates every other process on this Linux box whose
 * environment carries `OPENCODE_TASK_ID=<taskId>`: TERM first, KILL for any
 * survivor after a second, then prints `KILLED=<count>`. A no-op when none
 * match, and on machines without /proc.
 */
export function buildTaskKillScript(taskId: string): string {
  const id = validateTaskId(taskId)
  return `killed=0
if [ -d /proc ]; then
  pids=
  for pid_dir in /proc/[0-9]*; do
    [ -r "$pid_dir/environ" ] || continue
    pid=\${pid_dir#/proc/}
    [ "$pid" = "$$" ] && continue
    [ "$pid" = "$PPID" ] && continue
    if ( tr '\\000' '\\n' < "$pid_dir/environ" 2>/dev/null | grep -Fqx 'OPENCODE_TASK_ID=${id}' 2>/dev/null ) 2>/dev/null; then
      pids="$pids $pid"
    fi
  done
  for pid in $pids; do
    if kill -TERM "$pid" 2>/dev/null; then
      killed=$((killed + 1))
    fi
  done
  if [ "$killed" -gt 0 ]; then
    sleep 1
    for pid in $pids; do
      if kill -0 "$pid" 2>/dev/null && [ -r "/proc/$pid/environ" ]; then
        if ( tr '\\000' '\\n' < "/proc/$pid/environ" 2>/dev/null | grep -Fqx 'OPENCODE_TASK_ID=${id}' 2>/dev/null ) 2>/dev/null; then
          kill -KILL "$pid" 2>/dev/null
        fi
      fi
    done
  fi
fi
printf 'KILLED=%s\\n' "$killed"`
}

/**
 * POSIX sh that prints `BUSY=1` when this Linux box's `opencode-link` or
 * `opencode-worker` daemon has a live direct child besides this probe's own
 * process chain (its shell, parent and grandparent), and `BUSY=0` otherwise.
 * Read-only, and a no-op off Linux.
 *
 * Only legacy pre-reload leases (and adopted pre-pick shells) use it: they carry
 * no `OPENCODE_TASK_ID`, so without this check a reload would release a run
 * that is still executing.
 */
export function buildLegacyWorkerBusyScript(opts: { procRoot?: string } = {}): string {
  const rawProcRoot = opts.procRoot ?? "/proc"
  if (!rawProcRoot || rawProcRoot.includes("\0")) {
    throw new Error("Invalid procRoot")
  }
  const procRoot = rawProcRoot.replace(/\/+$/, "") || "/"
  const quotedProcRoot = "'" + procRoot.replace(/'/g, "'\\''") + "'"
  return `proc_root=${quotedProcRoot}
if [ ! -d "$proc_root" ] || [ ! -r "$proc_root/self/comm" ]; then
  printf 'BUSY=0\\n'
  exit 0
fi
if [ "$(uname -s 2>/dev/null)" != "Linux" ]; then
  printf 'BUSY=0\\n'
  exit 0
fi

# Avoid spawning one process per pid or thread on busy hosts.
read_status_field() {
  field_value=""
  while read -r key value rest; do
    if [ "$key" = "$2" ]; then field_value=$value; break; fi
  done 2>/dev/null < "$1" || :
}
# Our own process chain: this probe, its parent, and its grandparent.
ancestors="$$"
chain_pid=$PPID
chain_steps=2
while [ "$chain_steps" -gt 0 ] && [ -n "$chain_pid" ] && [ "$chain_pid" != "0" ] && [ "$chain_pid" != "1" ]; do
  case " $ancestors " in
    *" $chain_pid "*) break ;;
  esac
  ancestors="$ancestors $chain_pid"
  read_status_field "$proc_root/$chain_pid/status" PPid:
  chain_pid=$field_value
  chain_steps=$((chain_steps - 1))
done

busy=0
for pid_dir in "$proc_root"/[0-9]*; do
  [ -r "$pid_dir/comm" ] || continue
  IFS= read -r comm 2>/dev/null < "$pid_dir/comm" || [ -n "$comm" ] || continue
  case "$comm" in
    opencode-worker|opencode-link) ;;
    *) continue ;;
  esac
  worker_pid=\${pid_dir##*/}
  # Read every thread's children file so a child forked off the main thread is
  # still seen when the main thread only holds this probe's own shell.
  children=""
  for task_children in "$pid_dir"/task/[0-9]*/children; do
    [ -r "$task_children" ] || continue
    task_list=""
    IFS= read -r task_list 2>/dev/null < "$task_children" || :
    case "$task_list" in
      *[0-9]*) children="$children $task_list" ;;
    esac
  done
  if [ -z "$children" ]; then
    # Some kernels lack the children file; fall back to the parent field.
    for candidate_dir in "$proc_root"/[0-9]*; do
      [ -r "$candidate_dir/status" ] || continue
      candidate_pid=\${candidate_dir##*/}
      read_status_field "$candidate_dir/status" PPid:
      candidate_parent=$field_value
      [ "$candidate_parent" = "$worker_pid" ] || continue
      children="$children $candidate_pid"
    done
  fi
  for child_pid in $children; do
    case " $ancestors " in
      *" $child_pid "*) continue ;;
    esac
    [ "$child_pid" = "$worker_pid" ] && continue
    # Zombies and dead tasks are not running anything.
    read_status_field "$proc_root/$child_pid/status" State:
    child_state=$field_value
    case "$child_state" in
      ""|Z|X) continue ;;
    esac
    busy=1
    break
  done
  [ "$busy" -eq 1 ] && break
done

printf 'BUSY=%s\\n' "$busy"`
}

/* -------------------------------------------------------------------------- */
/* SSH                                                                        */
/* -------------------------------------------------------------------------- */

/** Build the ssh argv. Pure so the flag set can be unit tested. */
export function buildSshArgs(target: string, controlPath: string): string[] {
  if (!target) throw new Error("SSH target is empty")
  if (target.startsWith("-")) throw new Error("Invalid SSH target: " + target)
  // Whitespace and control characters would let a target smuggle extra tokens.
  if (/[\s\x00-\x1f\x7f]/.test(target)) throw new Error("Invalid SSH target: " + target)

  return [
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
    "ControlPath=" + controlPath,
    "-o",
    "ControlPersist=120",
    "--",
    target,
    "sh -s",
  ]
}

async function runSsh(
  target: string,
  script: string,
  timeoutMs: number,
  controlDir: string,
  signal?: AbortSignal,
): Promise<string> {
  // Validate the target before doing any filesystem work.
  const argv = buildSshArgs(target, sshControlPath(controlDir, target))
  try {
    mkdirSync(controlDir, { recursive: true, mode: 0o700 })
  } catch (err) {
    const reason = err instanceof Error ? err.message : String(err)
    throw new Error("Cannot create SSH control directory: " + reason)
  }

  const result = await runProcess(argv, {
    stdin: script,
    timeoutMs,
    signal,
  })
  if (result.code !== 0) {
    throw new Error(lastLine(result.stderr) || "ssh exited with code " + result.code)
  }
  return result.stdout
}

function sshControlPath(controlDir: string, target: string): string {
  const digest = createHash("sha256").update(target).digest("hex").slice(0, 16)
  const candidate = join(controlDir, digest)
  // A too-long socket path fails cryptically; fall back to a short temp name.
  if (Buffer.byteLength(candidate) < MAX_CONTROL_PATH_BYTES) return candidate
  return join("/tmp", "oc-ssh-" + digest)
}

/* -------------------------------------------------------------------------- */
/* Process & HTTP helpers                                                     */
/* -------------------------------------------------------------------------- */

interface ProcessResult {
  stdout: string
  stderr: string
  code: number
}

async function runProcess(
  argv: string[],
  opts: { stdin?: string; timeoutMs: number; signal?: AbortSignal },
): Promise<ProcessResult> {
  if (opts.signal?.aborted) throw new Error("Command aborted")

  const proc = Bun.spawn(argv, {
    stdin: opts.stdin === undefined ? "ignore" : "pipe",
    stdout: "pipe",
    stderr: "pipe",
  })

  let stopReason: "timeout" | "abort" | null = null
  let resolveStop: (reason: "timeout" | "abort") => void = () => {}
  const stopped = new Promise<"timeout" | "abort">((resolve) => {
    resolveStop = resolve
  })

  const kill = (): void => {
    try {
      proc.kill(9)
    } catch {
      // Already gone.
    }
    // Drop the readers too: a grandchild may still hold the pipe open.
    for (const stream of [proc.stdout, proc.stderr]) {
      if (stream) void stream.cancel().catch(() => {})
    }
  }

  const timer = setTimeout(() => {
    if (stopReason) return
    stopReason = "timeout"
    kill()
    resolveStop("timeout")
  }, opts.timeoutMs)

  const onAbort = (): void => {
    if (stopReason) return
    stopReason = "abort"
    kill()
    resolveStop("abort")
  }
  if (opts.signal) opts.signal.addEventListener("abort", onAbort, { once: true })

  // Send the script now and close stdin immediately: ssh treats EOF as the end.
  if (opts.stdin !== undefined && proc.stdin) {
    try {
      proc.stdin.write(opts.stdin)
      await proc.stdin.end()
    } catch {
      // The remote may have rejected the connection before reading stdin.
    }
  }

  const finished = Promise.all([
    readStream(proc.stdout),
    readStream(proc.stderr),
    proc.exited,
  ]).then(([stdout, stderr, code]) => ({ kind: "done" as const, stdout, stderr, code }))
  // After a kill the orphaned pipe may stay open; don't report an unhandled rejection.
  finished.catch(() => {})

  try {
    const result = await Promise.race([
      finished,
      stopped.then((reason) => ({ kind: "stopped" as const, reason })),
    ])
    if (result.kind === "stopped") {
      throw new Error(
        result.reason === "timeout"
          ? "Command timed out after " + opts.timeoutMs + "ms"
          : "Command aborted",
      )
    }
    return { stdout: result.stdout, stderr: result.stderr, code: result.code }
  } finally {
    clearTimeout(timer)
    opts.signal?.removeEventListener("abort", onAbort)
  }
}

async function readStream(stream: ReadableStream<Uint8Array> | undefined): Promise<string> {
  if (!stream) return ""
  return new Response(stream).text()
}

interface JsonResponse {
  ok: boolean
  status: number
  json: unknown
}

interface DiscoveredResponse extends JsonResponse {
  connection: ServerConnection
}

async function requestJson(
  fetchImpl: typeof fetch,
  url: string,
  init: RequestInit,
): Promise<JsonResponse> {
  const res = await fetchImpl(url, init)
  let json: unknown
  try {
    json = await res.json()
  } catch {
    json = undefined
  }
  const ok = typeof res.ok === "boolean" ? res.ok : res.status >= 200 && res.status < 300
  return { ok, status: res.status, json }
}

/**
 * Send a request to the discovered server, retrying once with a freshly read
 * service.json when the cached URL or credentials are rejected (401) or the
 * connection cannot be made. Unsafe methods are only retried on an explicit
 * 401, which the server returns before executing anything.
 */
async function requestWithDiscovery(
  discovery: Discovery,
  fetchImpl: typeof fetch,
  path: string,
  init: RequestInit,
  opts: { retryOnNetwork?: boolean } = {},
): Promise<DiscoveredResponse> {
  const attempt = async (): Promise<DiscoveredResponse> => {
    const connection = await discovery.discover()
    const res = await requestJson(fetchImpl, connection.baseUrl + path, {
      ...init,
      headers: buildHeaders(connection.authHeader, init.body !== undefined),
    })
    return { ...res, connection }
  }

  let first: DiscoveredResponse
  try {
    first = await attempt()
  } catch (err) {
    if (opts.retryOnNetwork === false) throw err
    discovery.invalidate()
    return attempt()
  }
  if (first.status !== 401) return first
  discovery.invalidate()
  return attempt()
}

/**
 * Send a request to the discovered server with the shell API's retry policy:
 * GET requests also retry after a network error, POSTs only after an explicit 401.
 */
function apiFetch(
  discovery: Discovery,
  fetchImpl: typeof fetch,
  path: string,
  init: RequestInit,
): Promise<DiscoveredResponse> {
  return requestWithDiscovery(discovery, fetchImpl, path, init, {
    retryOnNetwork: (init.method ?? "GET").toUpperCase() !== "POST",
  })
}

/** Turn a failed shell response into an Error, flagging very old servers. */
function shellResponseError(res: JsonResponse, fallback: string): Error {
  const message = responseMessage(res, fallback)
  if (message.includes("failed to spawn")) return new Error(OLD_SERVER_ERROR)
  return new Error(message)
}

/** Normalize a `/api/shell/:id` payload into a shell status. */
function normalizeShellStatus(
  payload: Record<string, unknown> | undefined,
): ShellStatusInfo {
  const exitCode =
    payload && typeof payload.exit === "number"
      ? payload.exit
      : payload && typeof payload.exitCode === "number"
        ? payload.exitCode
        : null
  const raw = payload && typeof payload.status === "string" ? payload.status : ""

  let status: ShellStatusInfo["status"]
  if (raw === "missing") status = "missing"
  else if (
    raw === "failed" ||
    raw === "error" ||
    raw === "killed" ||
    raw === "cancelled" ||
    raw === "canceled" ||
    raw === "timeout" ||
    raw === "timedout" ||
    raw === "timed-out"
  ) {
    status = "failed"
  } else if (raw === "exited" || raw === "completed" || raw === "done") {
    status = "exited"
  } else if (raw === "" && exitCode !== null) {
    status = "exited"
  } else {
    status = "running"
  }

  const info: ShellStatusInfo = { status, exitCode }
  if (payload && typeof payload.pid === "number") info.pid = payload.pid
  return info
}

function buildHeaders(authHeader: string | undefined, json: boolean): Record<string, string> {
  const headers: Record<string, string> = {}
  if (json) headers["content-type"] = "application/json"
  if (authHeader) headers.authorization = authHeader
  return headers
}

/** Unwrap the common `{ data: ... }` envelope, falling back to the raw body. */
function payloadOf(json: unknown): unknown {
  if (json && typeof json === "object" && "data" in json) {
    const data = (json as { data?: unknown }).data
    if (data !== undefined) return data
  }
  return json
}

function responseMessage(res: JsonResponse, fallback: string): string {
  for (const candidate of [payloadOf(res.json), res.json]) {
    if (!candidate || typeof candidate !== "object") continue
    const obj = candidate as { message?: unknown; error?: unknown }
    if (typeof obj.message === "string" && obj.message.length > 0) return obj.message
    if (typeof obj.error === "string" && obj.error.length > 0) return obj.error
  }
  return fallback + " (HTTP " + res.status + ")"
}

// Matches OpenCode's `Machine.Name` (2..63 chars, lowercase DNS-like label, never `local`).
const MACHINE_NAME_RE = /^[a-z][a-z0-9-]{1,62}$/
const PLATFORM_TOKEN_RE = /^[A-Za-z][A-Za-z0-9_-]*$/

/**
 * Split a device `platform` string (`"linux/x64"`, `"darwin/arm64"`, or OS-only
 * `"linux"`) into `{ os, arch }`. Empty, malformed, and user-agent-like values
 * are ignored.
 */
function parseDevicePlatform(value: unknown): { os?: string; arch?: string } {
  if (typeof value !== "string") return {}
  const trimmed = value.trim()
  if (!trimmed) return {}
  const parts = trimmed.split("/")
  if (parts.length > 2) return {}
  const os = parts[0].trim()
  if (!os || !PLATFORM_TOKEN_RE.test(os)) return {}
  if (parts.length === 1) return { os }
  const arch = parts[1].trim()
  if (!arch) return { os }
  if (!PLATFORM_TOKEN_RE.test(arch)) return {}
  return { os, arch }
}

/**
 * Map a worker row of `/api/experimental/device` onto the older machine shape.
 * Clients, legacy token rows, and workers without a valid `workerName` map to
 * null (never falling back to the display `name` or opaque `dev_*` `id`).
 */
function deviceToMachine(value: unknown): unknown {
  if (!value || typeof value !== "object" || Array.isArray(value)) return null
  const device = value as Record<string, unknown>
  if (device.legacy === true || device.capability !== "worker") return null
  const workerName = typeof device.workerName === "string" ? device.workerName.trim() : ""
  if (!workerName || workerName === "local" || !MACHINE_NAME_RE.test(workerName)) return null
  const status =
    device.status && typeof device.status === "object" && !Array.isArray(device.status)
      ? { ...(device.status as Record<string, unknown>) }
      : {}
  const platform = parseDevicePlatform(device.platform)
  if (platform.os && (typeof status.os !== "string" || status.os.trim().length === 0)) {
    status.os = platform.os
  }
  if (platform.arch && (typeof status.arch !== "string" || status.arch.trim().length === 0)) {
    status.arch = platform.arch
  }
  return { id: workerName, status }
}

function normalizeMachine(value: unknown): PairedMachineInfo | null {
  if (!value || typeof value !== "object" || Array.isArray(value)) return null
  const item = value as Record<string, unknown>
  if (typeof item.id !== "string" || item.id.length === 0 || item.id === "local") return null

  const rawStatus =
    item.status && typeof item.status === "object" && !Array.isArray(item.status)
      ? (item.status as Record<string, unknown>)
      : {}
  const type = rawStatus.type
  const status: PairedMachineInfo["status"] = {
    type:
      type === "online" || type === "offline" || type === "unpaired" || type === "incompatible"
        ? type
        : "offline",
  }

  if (typeof rawStatus.os === "string" && rawStatus.os.trim().length > 0) status.os = rawStatus.os.trim()
  if (typeof rawStatus.arch === "string" && rawStatus.arch.trim().length > 0) status.arch = rawStatus.arch.trim()
  if (typeof rawStatus.version === "string" && rawStatus.version.trim().length > 0) {
    status.version = rawStatus.version.trim()
  }

  const connection = normalizeConnection(rawStatus.connection)
  if (connection) status.connection = connection

  return { id: item.id, status }
}

function normalizeConnection(
  value: unknown,
): { type: string; route?: { path?: string; rtt?: number } } | undefined {
  if (!value || typeof value !== "object" || Array.isArray(value)) return undefined
  const raw = value as Record<string, unknown>
  if (typeof raw.type !== "string" || raw.type.length === 0) return undefined

  const connection: { type: string; route?: { path?: string; rtt?: number } } = {
    type: raw.type,
  }
  if (raw.route && typeof raw.route === "object" && !Array.isArray(raw.route)) {
    const rawRoute = raw.route as Record<string, unknown>
    const route: { path?: string; rtt?: number } = {}
    if (typeof rawRoute.path === "string" && rawRoute.path.length > 0) route.path = rawRoute.path
    if (typeof rawRoute.rtt === "number" && Number.isFinite(rawRoute.rtt)) {
      route.rtt = rawRoute.rtt
    }
    if (Object.keys(route).length > 0) connection.route = route
  }
  return connection
}

/* -------------------------------------------------------------------------- */
/* Time helpers                                                               */
/* -------------------------------------------------------------------------- */

interface Clock {
  signal: AbortSignal
  didTimeOut(): boolean
  dispose(): void
}

function startClock(timeoutMs: number, external?: AbortSignal): Clock {
  const controller = new AbortController()
  let timedOut = false

  const onExternalAbort = (): void => controller.abort()
  if (external) {
    if (external.aborted) controller.abort()
    else external.addEventListener("abort", onExternalAbort, { once: true })
  }

  const timer = setTimeout(() => {
    timedOut = true
    controller.abort()
  }, timeoutMs)

  return {
    signal: controller.signal,
    didTimeOut: () => timedOut,
    dispose() {
      clearTimeout(timer)
      external?.removeEventListener("abort", onExternalAbort)
    },
  }
}

function delay(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal.aborted) {
      reject(new Error("Command aborted"))
      return
    }
    let timer: ReturnType<typeof setTimeout>
    const onAbort = (): void => {
      clearTimeout(timer)
      reject(new Error("Command aborted"))
    }
    timer = setTimeout(() => {
      signal.removeEventListener("abort", onAbort)
      resolve()
    }, ms)
    signal.addEventListener("abort", onAbort, { once: true })
  })
}

function lastLine(text: string): string {
  const lines = text
    .split(/\r?\n/)
    .map((line) => line.trim())
    .filter((line) => line.length > 0)
  return lines.length > 0 ? lines[lines.length - 1] : ""
}