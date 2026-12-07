/**
 * Per-task cgroup, Docker label and proxy scoping for task sandboxes.
 *
 * A task owns one systemd user slice (so every process it starts, including
 * docker's, lives in one cgroup), a Docker API proxy socket that stamps its
 * containers, networks and volumes with an "opencode.task" label and a
 * HostConfig CgroupParent, and three POSIX sh scripts the daemon runs over
 * SSH: liveness, cleanup, and an idle-box sweep. Everything here is pure
 * string building so the same code runs on any box.
 */

/** Task ids come from the caller, so they are restricted to a shell-safe alphabet. */
const TASK_ID_RE = /^[a-zA-Z0-9_-]{1,80}$/

/**
 * Reject anything that is not a bounded [a-zA-Z0-9_-] task id.
 *
 * Every other builder calls this first, so a hostile id can never reach a
 * script, a slice name, a Docker filter or a socket path.
 */
export function assertSafeTaskId(taskId: string): string {
  if (typeof taskId !== "string" || !TASK_ID_RE.test(taskId)) {
    throw new Error("unsafe task id: " + JSON.stringify(String(taskId)))
  }
  return taskId
}

/** Systemd slice unit name for a task, e.g. opencode-task-tsk-abc123.slice. */
export function taskSliceName(taskId: string): string {
  const safe = assertSafeTaskId(taskId).replace(/_/g, "-")
  return "opencode-task-" + safe + ".slice"
}

/**
 * Systemd user service unit for a task's Docker API proxy, e.g.
 * opencode-task-tsk-abc123-proxy.service. It lives inside the task's slice but
 * is excluded from liveness so a surviving proxy never keeps a lease alive.
 */
export function taskProxyUnitName(taskId: string): string {
  const safe = assertSafeTaskId(taskId).replace(/_/g, "-")
  return "opencode-task-" + safe + "-proxy.service"
}

/** Unix socket name for a task's Docker API proxy. */
export function taskProxySocketName(taskId: string): string {
  const safe = assertSafeTaskId(taskId).replace(/_/g, "-")
  return "opencode-docker-" + safe + ".sock"
}

/** Quote one string for POSIX sh, single-quoting so no character can expand. */
function shQuote(value: string): string {
  return "'" + String(value).replace(/'/g, "'\\''") + "'"
}

/**
 * The proxy source embedded in every wrapped command. It is written to
 * /tmp/opencode-docker-proxy.js by the wrapper and run with bun.
 */
export const DOCKER_PROXY_JS: string = String.raw`/**
 * Zero-dependency Docker API proxy, run with bun.
 * Usage: bun /tmp/opencode-docker-proxy.js <listenSock> <taskId> [upstreamSock]
 *
 * Every request is forwarded byte for byte except create calls whose body is
 * fully framed by Content-Length: those get the task label (and, for
 * containers, a CgroupParent) added to their JSON. Hijacked, chunked and
 * streaming traffic (attach/exec/logs) is piped raw, exactly like the daemon.
 */
const net = require("node:net")
const fs = require("node:fs")

const listenSock = process.argv[2]
const taskId = process.argv[3]
const upstreamSock = process.argv[4] || "/var/run/docker.sock"
if (!listenSock || !taskId) {
  console.error("usage: bun opencode-docker-proxy.js <listenSock> <taskId> [upstreamSock]")
  process.exit(2)
}
const cgroupParent = process.env.OPENCODE_DOCKER_CGROUP_PARENT || ""
const CREATE_RE = /\/(?:v[0-9.]+\/)?(containers|networks|volumes)\/create(?:\?|$)/
const HEAD_LIMIT = 1024 * 1024

function unlinkQuiet(file) { try { fs.unlinkSync(file) } catch (e) {} }
function shutdown() { unlinkQuiet(listenSock); process.exit(0) }
process.on("SIGTERM", shutdown)
process.on("SIGINT", shutdown)
unlinkQuiet(listenSock)

function parseHead(text) {
  const lines = text.split("\r\n")
  const first = (lines.shift() || "").split(" ")
  const headers = {}
  for (const line of lines) {
    const at = line.indexOf(":")
    if (at > 0) headers[line.slice(0, at).trim().toLowerCase()] = line.slice(at + 1).trim()
  }
  return { method: first[0] || "", path: first[1] || "", headers: headers }
}

function rewriteBody(raw, endpoint) {
  let body
  try { body = JSON.parse(raw.toString("utf8")) } catch (e) { return raw }
  if (!body || typeof body !== "object" || Array.isArray(body)) return raw
  const labels = body.Labels && typeof body.Labels === "object" ? body.Labels : {}
  body.Labels = Object.assign({}, labels, { "opencode.task": taskId })
  if (cgroupParent && endpoint === "containers") {
    const host = body.HostConfig && typeof body.HostConfig === "object" ? body.HostConfig : {}
    body.HostConfig = Object.assign({}, host, { CgroupParent: cgroupParent })
  }
  return Buffer.from(JSON.stringify(body), "utf8")
}

function headWithLength(head, length) {
  const out = [head.method + " " + head.path + " HTTP/1.1"]
  let sawLength = false
  for (const name of Object.keys(head.headers)) {
    if (name === "content-length") { out.push("Content-Length: " + length); sawLength = true }
    else if (name === "transfer-encoding" || name === "connection") continue
    else out.push(name + ": " + head.headers[name])
  }
  if (!sawLength) out.push("Content-Length: " + length)
  out.push("Connection: close")
  return Buffer.from(out.join("\r\n") + "\r\n\r\n", "latin1")
}

function headWithClose(head) {
  const out = [head.method + " " + head.path + " HTTP/1.1"]
  for (const name of Object.keys(head.headers)) {
    if (name === "connection") continue
    out.push(name + ": " + head.headers[name])
  }
  out.push("Connection: close")
  return Buffer.from(out.join("\r\n") + "\r\n\r\n", "latin1")
}

function tryDecodeChunked(buf) {
  const parts = []
  let pos = 0
  while (true) {
    const crlf = buf.indexOf("\r\n", pos)
    if (crlf < 0) return null
    const sizeHex = buf.subarray(pos, crlf).toString("latin1").split(";")[0].trim()
    const size = Number.parseInt(sizeHex, 16)
    if (!Number.isFinite(size) || size < 0) return null
    pos = crlf + 2
    if (size === 0) {
      const end = buf.indexOf("\r\n", pos)
      if (end < 0) return null
      return { payload: Buffer.concat(parts), rest: buf.subarray(end + 2) }
    }
    if (buf.length < pos + size + 2) return null
    parts.push(buf.subarray(pos, pos + size))
    pos += size + 2
  }
}

function forward(socket, initial) {
  const upstream = net.connect(upstreamSock)
  upstream.on("error", function () { socket.destroy() })
  socket.on("error", function () { upstream.destroy() })
  socket.on("close", function () { upstream.destroy() })
  upstream.on("connect", function () {
    if (initial && initial.length) upstream.write(initial)
    socket.pipe(upstream)
    upstream.pipe(socket)
    socket.resume()
  })
}

const server = net.createServer(function (socket) {
  socket.on("error", function () {})
  let buf = Buffer.alloc(0)
  let head = null
  let endpoint = ""
  let want = -1
  let body = null
  let settled = false

  function onData(chunk) {
    if (settled) return
    buf = Buffer.concat([buf, chunk])
    if (!head) {
      const end = buf.indexOf("\r\n\r\n")
      if (end < 0) {
        if (buf.length > HEAD_LIMIT) socket.destroy()
        return
      }
      const raw = buf
      const parsed = parseHead(buf.subarray(0, end).toString("latin1"))
      buf = buf.subarray(end + 4)
      const chunked = /chunked/i.test(parsed.headers["transfer-encoding"] || "")
      const length = Number.parseInt(parsed.headers["content-length"] || "", 10)
      const match = CREATE_RE.exec(parsed.path)
      const isUpgrade = Boolean(parsed.headers["upgrade"]) || /upgrade/i.test(parsed.headers["connection"] || "")
      if (parsed.method !== "POST" || !match || (!chunked && !(length >= 0))) {
        settled = true
        socket.removeListener("data", onData)
        socket.pause()
        const out = isUpgrade ? raw : Buffer.concat([headWithClose(parsed), buf])
        forward(socket, out)
        return
      }
      head = parsed
      endpoint = match[1]
      want = chunked ? -2 : length
      body = Buffer.alloc(0)
    }
    body = Buffer.concat([body, buf])
    buf = Buffer.alloc(0)
    let rawBody = null
    let rest = Buffer.alloc(0)
    if (want === -2) {
      const dec = tryDecodeChunked(body)
      if (!dec) return
      rawBody = dec.payload
      rest = dec.rest
    } else {
      if (body.length < want) return
      rawBody = body.subarray(0, want)
      rest = body.subarray(want)
    }
    settled = true
    socket.removeListener("data", onData)
    socket.pause()
    const payload = rewriteBody(rawBody, endpoint)
    forward(socket, Buffer.concat([headWithLength(head, payload.length), payload, rest]))
  }

  socket.on("data", onData)
})

server.on("error", function (err) {
  console.error("opencode-docker-proxy: " + err.message)
  process.exit(1)
})
server.listen(listenSock, function () {
  try { fs.chmodSync(listenSock, 0o600) } catch (e) {}
})
`

/** Base64 of the proxy, embedded once so every wrapper writes identical bytes. */
const PROXY_B64 = Buffer.from(DOCKER_PROXY_JS, "utf8").toString("base64")

/**
 * The proxy boot snippet wrapped around a task command. It only runs when a
 * real Docker socket and bun are present; otherwise Docker just isn't proxied.
 */
function dockerProxySnippet(taskId: string): string[] {
  const safe = taskId.replace(/_/g, "-")
  const sock = "/run/user/$(id -u)/opencode-docker-" + safe + ".sock"
  const pidf = "/run/user/$(id -u)/opencode-docker-" + safe + ".pid"
  const proxyUnit = taskProxyUnitName(taskId)
  const sliceUnit = taskSliceName(taskId)
  const proxyEnv = shQuote("OPENCODE_DOCKER_PROXY_TASK=" + taskId)
  return [
    "if [ -S /var/run/docker.sock ] && command -v bun >/dev/null 2>&1; then",
    '  sock="' + sock + '"',
    '  pidf="' + pidf + '"',
    '  proxy="/tmp/opencode-docker-proxy.js"',
    '  if [ ! -f "$proxy" ] || ! printf %s ' + shQuote(PROXY_B64) + ' | base64 -d 2>/dev/null | cmp -s - "$proxy"; then',
    '    printf %s ' + shQuote(PROXY_B64) + ' | base64 -d 2>/dev/null > "$proxy.$$.tmp" && mv -f "$proxy.$$.tmp" "$proxy"',
    "  fi",
    // A socket file with no live owner (stale after a crash or reboot) must
    // never suppress the proxy boot, so only a socket plus a live pid counts.
    '  if [ ! -S "$sock" ] || [ ! -f "$pidf" ] || ! kill -0 "$(cat "$pidf" 2>/dev/null)" 2>/dev/null; then',
    '    rm -f "$sock" "$pidf"',
    '    proxy_unit=' + shQuote(proxyUnit),
    '    slice_unit=' + shQuote(sliceUnit),
    // The proxy is its own transient service inside the task's slice, so it
    // shares the cgroup but is not the task's work. It never inherits
    // OPENCODE_TASK_ID; it is tagged with OPENCODE_DOCKER_PROXY_TASK instead.
    '    if command -v systemd-run >/dev/null 2>&1 && [ -S "/run/user/$(id -u)/bus" ]; then',
    '      systemctl --user stop "$proxy_unit" >/dev/null 2>&1 || true',
    '      systemctl --user reset-failed "$proxy_unit" >/dev/null 2>&1 || true',
    "      systemd-run --user --quiet --no-block --unit=\"$proxy_unit\" --slice=\"$slice_unit\" --collect \\",
    "        -E " + proxyEnv + " -- env -u OPENCODE_TASK_ID bun /tmp/opencode-docker-proxy.js \"$sock\" " + shQuote(taskId) + " >/dev/null 2>&1 || true",
    "      i=0",
    '      while [ "$i" -lt 10 ] && [ ! -S "$sock" ]; do sleep 0.1; i=$((i+1)); done',
    '      pid=$(systemctl --user show -p MainPID --value "$proxy_unit" 2>/dev/null || true)',
    "      case \"$pid\" in ''|*[!0-9]*) pid=\"\" ;; esac",
    '      if [ -n "$pid" ] && [ "$pid" != "0" ]; then printf \'%s\\n\' "$pid" > "$pidf"; fi',
    "    else",
    "      nohup env -u OPENCODE_TASK_ID " + proxyEnv + " bun /tmp/opencode-docker-proxy.js \"$sock\" " + shQuote(taskId) + ' >/dev/null 2>&1 & echo $! > "$pidf"',
    "      i=0",
    '      while [ "$i" -lt 10 ] && [ ! -S "$sock" ]; do sleep 0.1; i=$((i+1)); done',
    "    fi",
    "  fi",
    '  export DOCKER_HOST="unix://$sock"',
    "fi",
  ]
}

/**
 * Wrap a command so it runs inside a task's systemd user slice and, when
 * asked, behind the Docker proxy. macOS has no systemd, so it gets the
 * environment and the plain command.
 */
export function wrapCommandInTaskScope(
  taskId: string,
  command: string,
  opts: { dockerProxy?: boolean; os?: string | null } = {},
): string {
  const id = assertSafeTaskId(taskId)
  const os = typeof opts.os === "string" ? opts.os.toLowerCase() : ""
  const lines = [
    "export OPENCODE_TASK_ID=" + shQuote(id),
    "export TESTCONTAINERS_RYUK_DISABLED=true",
  ]
  if (os === "darwin" || os === "macos") {
    lines.push(command)
    return lines.join("\n")
  }
  if (opts.dockerProxy) lines.push(...dockerProxySnippet(id))
  const quoted = shQuote(command)
  lines.push(
    'if command -v systemd-run >/dev/null 2>&1 && [ -S "/run/user/$(id -u)/bus" ]; then',
    "  systemd-run --user --quiet --scope --slice=" + taskSliceName(id) + " -- sh -c " + quoted,
    "else",
    "  sh -c " + quoted,
    "fi",
  )
  return lines.join("\n")
}

/**
 * POSIX sh that prints ALIVE=1 if any part of a task is still running.
 *
 * The task's slice also hosts its Docker proxy service, which is not task
 * work: that cgroup is pruned and any proxy process is skipped in the /proc
 * fallback, so a surviving proxy can never keep a dead lease alive.
 */
export function buildCgroupAliveScript(taskId: string): string {
  const id = assertSafeTaskId(taskId)
  const envNeedle = shQuote("OPENCODE_TASK_ID=" + id)
  const proxyDir = taskProxyUnitName(id)
  return [
    "set -u",
    "cg=$(systemctl --user show -p ControlGroup --value " + shQuote(taskSliceName(id)) + " 2>/dev/null || true)",
    'if [ -n "$cg" ] && [ -d "/sys/fs/cgroup$cg" ]; then',
    '  proxy_dir="/sys/fs/cgroup$cg/' + proxyDir + '"',
    "  if find \"/sys/fs/cgroup$cg\" -path \"$proxy_dir\" -prune -o -name cgroup.procs -type f -exec grep -q '[0-9]' {} + 2>/dev/null; then",
    "    echo ALIVE=1",
    "    exit 0",
    "  fi",
    "fi",
    'if command -v docker >/dev/null 2>&1 && [ -n "$(docker ps -q --filter label=opencode.task=' + id + ' 2>/dev/null)" ]; then',
    "  echo ALIVE=1",
    "  exit 0",
    "fi",
    "for envf in /proc/[0-9]*/environ; do",
    '  [ -r "$envf" ] || continue',
    "  pid=${envf#/proc/}",
    "  pid=${pid%/environ}",
    '  [ "$pid" = "$$" ] && continue',
    '  [ "$pid" = "${PPID:-}" ] && continue',
    "  if tr '\\0' ' ' < \"/proc/$pid/cmdline\" 2>/dev/null | grep -qF 'opencode-docker-proxy'; then continue; fi",
    "  if tr '\\0' '\\n' < \"$envf\" 2>/dev/null | grep -qxF " + envNeedle + "; then",
    "    echo ALIVE=1",
    "    exit 0",
    "  fi",
    "done",
    "echo ALIVE=0",
  ].join("\n")
}

/** Docker containers, networks and volumes left behind with no task label. */
function unlabelledDockerSweepLines(indent: string): string[] {
  return [
    indent + "unlabelled=$(docker ps -a --format '{{.ID}} {{.Label \"opencode.task\"}} {{.Label \"opencode.keep\"}}' 2>/dev/null | awk '$2 == \"\" && $3 != \"true\" { print $1 }' || true)",
    indent + 'if [ -n "$unlabelled" ]; then docker rm -f $unlabelled >/dev/null 2>&1 || true; fi',
    indent + "tc_nets=$(docker network ls -q --filter label=org.testcontainers=true 2>/dev/null || true)",
    indent + 'if [ -n "$tc_nets" ]; then docker network rm $tc_nets >/dev/null 2>&1 || true; fi',
    indent + "tc_vols=$(docker volume ls -q --filter label=org.testcontainers=true 2>/dev/null || true)",
    indent + 'if [ -n "$tc_vols" ]; then docker volume rm $tc_vols >/dev/null 2>&1 || true; fi',
  ]
}

/**
 * POSIX sh that tears down a task's slice, proxy unit, containers and
 * stragglers. `sweepUnlabelled` is set when the box has no active leases, so
 * legacy Testcontainers leftovers (and any container with no opencode.task
 * label) are reclaimed too, except ones explicitly kept with opencode.keep.
 */
export function buildCgroupCleanupScript(taskId: string, opts: { sweepUnlabelled?: boolean } = {}): string {
  const id = assertSafeTaskId(taskId)
  const safe = id.replace(/_/g, "-")
  const envNeedle = shQuote("OPENCODE_TASK_ID=" + id)
  const proxyNeedle = shQuote("OPENCODE_DOCKER_PROXY_TASK=" + id)
  const pidf = "/run/user/$(id -u)/opencode-docker-" + safe + ".pid"
  const sock = "/run/user/$(id -u)/opencode-docker-" + safe + ".sock"
  const lines = [
    "systemctl --user stop " + shQuote(taskSliceName(id)) + " 2>/dev/null || true",
    "systemctl --user stop " + shQuote(taskProxyUnitName(id)) + " 2>/dev/null || true",
    "systemctl --user reset-failed " + shQuote(taskProxyUnitName(id)) + " 2>/dev/null || true",
    "if command -v docker >/dev/null 2>&1; then",
    "  ids=$(docker ps -aq --filter label=opencode.task=" + id + " 2>/dev/null || true)",
    '  if [ -n "$ids" ]; then docker rm -f $ids >/dev/null 2>&1 || true; fi',
    "  nets=$(docker network ls -q --filter label=opencode.task=" + id + " 2>/dev/null || true)",
    '  if [ -n "$nets" ]; then docker network rm $nets >/dev/null 2>&1 || true; fi',
    "  vols=$(docker volume ls -q --filter label=opencode.task=" + id + " 2>/dev/null || true)",
    '  if [ -n "$vols" ]; then docker volume rm $vols >/dev/null 2>&1 || true; fi',
  ]
  if (opts.sweepUnlabelled) lines.push(...unlabelledDockerSweepLines("  "))
  lines.push(
    "fi",
    'pidf="' + pidf + '"',
    'sock="' + sock + '"',
    'if [ -f "$pidf" ]; then',
    '  pid=$(cat "$pidf" 2>/dev/null || true)',
    '  case "$pid" in \'\'|*[!0-9]*) pid="" ;; esac',
    '  if [ -n "$pid" ] && [ "$pid" -gt 0 ] 2>/dev/null; then kill "$pid" 2>/dev/null || true; fi',
    "fi",
    'rm -f "$pidf" "$sock"',
    "for envf in /proc/[0-9]*/environ; do",
    '  [ -r "$envf" ] || continue',
    "  pid=${envf#/proc/}",
    "  pid=${pid%/environ}",
    '  [ "$pid" = "$$" ] && continue',
    '  [ "$pid" = "${PPID:-}" ] && continue',
    "  if tr '\\0' '\\n' < \"$envf\" 2>/dev/null | grep -qxF " + envNeedle + " || tr '\\0' '\\n' < \"$envf\" 2>/dev/null | grep -qxF " + proxyNeedle + "; then",
    '    kill -TERM "$pid" 2>/dev/null || true',
    "  fi",
    "done",
    "sleep 0.5",
    "for envf in /proc/[0-9]*/environ; do",
    '  [ -r "$envf" ] || continue',
    "  pid=${envf#/proc/}",
    "  pid=${pid%/environ}",
    '  [ "$pid" = "$$" ] && continue',
    '  [ "$pid" = "${PPID:-}" ] && continue',
    "  if tr '\\0' '\\n' < \"$envf\" 2>/dev/null | grep -qxF " + envNeedle + " || tr '\\0' '\\n' < \"$envf\" 2>/dev/null | grep -qxF " + proxyNeedle + "; then",
    '    kill -KILL "$pid" 2>/dev/null || true',
    "  fi",
    "done",
    "echo CLEANED=1",
  )
  return lines.join("\n")
}

/**
 * POSIX sh safety sweep for a Linux worker known to have no active leases:
 * nothing on it should still claim to belong to a task. Stops every stray
 * task slice and proxy service, removes labelled and unlabelled Testcontainers
 * leftovers (respecting opencode.keep=true) and kills stray proxies.
 */
export function buildIdleBoxSweepScript(): string {
  return [
    "units=$(systemctl --user list-units --type=slice --state=active --no-legend 'opencode-task-*.slice' 2>/dev/null | awk '{print $1}' || true)",
    "for unit in $units; do",
    '  systemctl --user stop "$unit" >/dev/null 2>&1 || true',
    "done",
    "proxy_units=$(systemctl --user list-units --type=service --state=active --no-legend 'opencode-task-*-proxy.service' 2>/dev/null | awk '{print $1}' || true)",
    "for unit in $proxy_units; do",
    '  systemctl --user stop "$unit" >/dev/null 2>&1 || true',
    '  systemctl --user reset-failed "$unit" >/dev/null 2>&1 || true',
    "done",
    "if command -v docker >/dev/null 2>&1; then",
    "  ids=$(docker ps -aq --filter label=opencode.task 2>/dev/null || true)",
    '  if [ -n "$ids" ]; then docker rm -f $ids >/dev/null 2>&1 || true; fi',
    "  nets=$(docker network ls -q --filter label=opencode.task 2>/dev/null || true)",
    '  if [ -n "$nets" ]; then docker network rm $nets >/dev/null 2>&1 || true; fi',
    "  vols=$(docker volume ls -q --filter label=opencode.task 2>/dev/null || true)",
    '  if [ -n "$vols" ]; then docker volume rm $vols >/dev/null 2>&1 || true; fi',
    ...unlabelledDockerSweepLines("  "),
    "fi",
    'for f in "/run/user/$(id -u)"/opencode-docker-*.pid; do',
    '  [ -f "$f" ] || continue',
    '  pid=$(cat "$f" 2>/dev/null || true)',
    '  case "$pid" in \'\'|*[!0-9]*) pid="" ;; esac',
    '  if [ -n "$pid" ] && [ "$pid" -gt 0 ] 2>/dev/null; then kill "$pid" 2>/dev/null || true; fi',
    '  rm -f "$f"',
    "done",
    'for f in "/run/user/$(id -u)"/opencode-docker-*.sock; do',
    '  [ -S "$f" ] || continue',
    '  rm -f "$f"',
    "done",
    "for envf in /proc/[0-9]*/environ; do",
    '  [ -r "$envf" ] || continue',
    "  pid=${envf#/proc/}",
    "  pid=${pid%/environ}",
    '  [ "$pid" = "$$" ] && continue',
    '  [ "$pid" = "${PPID:-}" ] && continue',
    "  if tr '\\0' '\\n' < \"$envf\" 2>/dev/null | grep -q '^OPENCODE_DOCKER_PROXY_TASK='; then",
    '    kill -TERM "$pid" 2>/dev/null || true',
    "  fi",
    "  if tr '\\0' ' ' < \"/proc/$pid/cmdline\" 2>/dev/null | grep -qF 'opencode-docker-proxy'; then",
    '    kill -TERM "$pid" 2>/dev/null || true',
    "  fi",
    "done",
    "echo SWEEP=ok",
  ].join("\n")
}