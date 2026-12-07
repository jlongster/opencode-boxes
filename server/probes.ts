/**
 * Read-only machine probes.
 *
 * Tier A is a fast (<30 ms) POSIX sh script that samples load, memory, PSI,
 * disk, boot identity and external claims. Tier B is a git checkout scanner
 * that records commit/dirty/worktree state without touching index locks.
 *
 * Both scripts only read. Every parser here is pure and never throws, because
 * it runs against arbitrary host output.
 */

import { basename } from "node:path"
import { MAX_BASELINE_AGE_MS, normalizeRepoSlug } from "./types.ts"
import type { Pressure } from "./types.ts"

export { normalizeRepoSlug } from "./types.ts"

/** Hard cap per scan so a huge projects folder can never hang a probe. */
const MAX_REPOS = 200

/**
 * Tier A: one `key=value` line per sample, best-effort on both Linux and Darwin.
 * Linux reads /proc; Darwin uses sysctl/vm_stat. No git, no python, no bash-isms.
 */
export const TIER_A_SCRIPT = `os=$(uname -s 2>/dev/null)
arch=$(uname -m 2>/dev/null)
printf 'os=%s\\narch=%s\\n' "$os" "$arch"
home_real=$(cd "$HOME" 2>/dev/null && pwd -P || echo "$HOME")
echo "home=$home_real"
case "$os" in
Linux)
  cores=$(nproc 2>/dev/null)
  [ -z "$cores" ] && cores=$(grep -c '^processor' /proc/cpuinfo 2>/dev/null)
  [ -n "$cores" ] && printf 'cores=%s\\n' "$cores"
  awk '{ printf "load1=%s\\nload5=%s\\nload15=%s\\n", $1, $2, $3 }' /proc/loadavg 2>/dev/null
  awk '/^cpu / { t = 0; for (i = 2; i <= NF; i++) t += $i; printf "cpu_active=%.0f\\ncpu_total=%.0f\\n", t - $5 - $6, t; exit }' /proc/stat 2>/dev/null
  awk '/^MemTotal:/ { t = $2 } /^MemAvailable:/ { a = $2 } END { if (t > 0) { printf "mem_total=%.0f\\n", t * 1024; if (a > 0) printf "mem_avail=%.0f\\nmem_used=%.0f\\n", a * 1024, (t - a) * 1024 } }' /proc/meminfo 2>/dev/null
  awk '{ printf "uptime=%.0f\\n", $1 }' /proc/uptime 2>/dev/null
  if [ -r /proc/pressure/memory ]; then
    awk '/^some / { for (i = 2; i <= NF; i++) if ($i ~ /^avg10=/) { split($i, p, "="); printf "psi_some=%s\\n", p[2] } } /^full / { for (i = 2; i <= NF; i++) if ($i ~ /^avg10=/) { split($i, p, "="); printf "psi_full=%s\\n", p[2] } }' /proc/pressure/memory 2>/dev/null
  fi
  boot_id=$(tr -d '[:space:]' < /proc/sys/kernel/random/boot_id 2>/dev/null)
  [ -n "$boot_id" ] && printf 'boot_id=%s\\n' "$boot_id"
  machine_uid=$(tr -d '[:space:]' < /etc/machine-id 2>/dev/null)
  [ -z "$machine_uid" ] && machine_uid=$(tr -d '[:space:]' < /var/lib/dbus/machine-id 2>/dev/null)
  [ -n "$machine_uid" ] && printf 'machine_uid=%s\\n' "$machine_uid"
  ;;
Darwin)
  cores=$(sysctl -n hw.ncpu 2>/dev/null)
  [ -n "$cores" ] && printf 'cores=%s\\n' "$cores"
  sysctl -n vm.loadavg 2>/dev/null | awk '{ if (NF >= 4) printf "load1=%s\\nload5=%s\\nload15=%s\\n", $2, $3, $4 }'
  mem_total=$(sysctl -n hw.memsize 2>/dev/null)
  mem_used=$(vm_stat 2>/dev/null | awk 'NR == 1 { for (i = 1; i <= NF; i++) if ($i ~ /^[0-9]+$/) { size = $i; break } } /^Pages active:/ { gsub("[.]", "", $3); used += $3 } /^Pages wired down:/ { gsub("[.]", "", $4); used += $4 } /^Pages occupied by compressor:/ { gsub("[.]", "", $5); used += $5 } END { if (size > 0) printf "%.0f\\n", used * size }')
  [ -n "$mem_total" ] && printf 'mem_total=%s\\n' "$mem_total"
  [ -n "$mem_used" ] && printf 'mem_used=%s\\n' "$mem_used"
  if [ -n "$mem_total" ] && [ -n "$mem_used" ]; then
    mem_avail=$((mem_total - mem_used))
    [ "$mem_avail" -lt 0 ] && mem_avail=0
    printf 'mem_avail=%s\\n' "$mem_avail"
  fi
  pressure=$(sysctl -n kern.memorystatus_vm_pressure_level 2>/dev/null)
  [ -n "$pressure" ] && printf 'pressure=%s\\n' "$pressure"
  boot=$(sysctl -n kern.boottime 2>/dev/null | awk '{ for (i = 1; i < NF; i++) if ($i == "sec" && $(i + 1) == "=") { v = $(i + 2); gsub(",", "", v); if (v ~ /^[0-9]+$/) print v; exit } }')
  now=$(date +%s 2>/dev/null)
  if [ -n "$boot" ]; then
    printf 'boot_id=%s\\n' "$boot"
    if [ -n "$now" ] && [ "$now" -ge "$boot" ]; then
      printf 'uptime=%s\\n' "$((now - boot))"
    fi
  fi
  ps -A -o %cpu= 2>/dev/null | awk -v c="$cores" '{ s += $1 } END { if (c > 0) { p = s / c; if (p < 0) p = 0; if (p > 100) p = 100; printf "cpu_percent=%.1f\\n", p } }'
  machine_uid=$(ioreg -rd1 -c IOPlatformExpertDevice 2>/dev/null | awk -F'"' '/IOPlatformUUID/ { print $4; exit }')
  [ -n "$machine_uid" ] && printf 'machine_uid=%s\\n' "$machine_uid"
  ;;
esac
df -Pk "$HOME" 2>/dev/null | awk 'NR == 2 { printf "disk_total=%.0f\\ndisk_free=%.0f\\n", $2 * 1024, $4 * 1024 }'
ext_claims=0
claims_dir="$HOME/.opencode-fleet/.claims"
if [ -d "$claims_dir" ]; then
  ext_claims=$(find "$claims_dir" -mindepth 1 -maxdepth 1 -type d 2>/dev/null | wc -l | tr -d '[:space:]')
fi
printf 'ext_claims=%s\\n' "$ext_claims"
`

/** Fields Tier A can produce. Every field is optional: a host may lack /proc or vm_stat. */
export interface TierAResult {
  os?: string
  arch?: string
  /** Canonical physical home directory of the probed user (absolute, symlinks resolved). */
  homeDir?: string
  cores?: number
  load1?: number
  load5?: number
  load15?: number
  memTotal?: number
  memUsed?: number
  memAvail?: number
  uptime?: number
  cpuActive?: number
  cpuTotal?: number
  psiSome?: number
  psiFull?: number
  bootId?: string
  machineUid?: string
  pressure?: Pressure
  cpuPercent?: number
  diskTotal?: number
  diskFree?: number
  extClaims?: number
}

const NUMERIC = /^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$/

function finite(value: string | undefined): number | undefined {
  if (value === undefined) return undefined
  const raw = value.trim()
  if (!NUMERIC.test(raw)) return undefined
  const n = Number(raw)
  return Number.isFinite(n) ? n : undefined
}

function nonNegative(value: string | undefined): number | undefined {
  const n = finite(value)
  return n !== undefined && n >= 0 ? n : undefined
}

function positive(value: string | undefined): number | undefined {
  const n = finite(value)
  return n !== undefined && n > 0 ? n : undefined
}

/** Counters, cores and claim counts must be whole numbers; 4.5 is malformed, not 4. */
function integer(value: string | undefined): number | undefined {
  const n = nonNegative(value)
  return n !== undefined && Number.isInteger(n) ? n : undefined
}

function token(value: string | undefined): string | undefined {
  const s = value?.trim()
  if (!s || s.length > 200) return undefined
  // Host identifiers never contain whitespace or control characters.
  return /^[^\s\x00-\x1f\x7f]+$/.test(s) ? s : undefined
}

function toPressure(value: string | undefined): Pressure | undefined {
  const n = integer(value)
  if (n === 1) return "normal"
  if (n === 2) return "warning"
  if (n === 4) return "critical"
  return undefined
}

/**
 * Parse Tier A output. Unknown keys and malformed values are ignored; if both
 * sides of the memory equation are known the third is derived, clamped at zero.
 */
export function parseTierA(text: string): TierAResult {
  const result: TierAResult = {}
  if (typeof text !== "string" || text.length === 0) return result

  const raw = new Map<string, string>()
  for (const line of text.split(/\r\n|\r|\n/)) {
    const sep = line.indexOf("=")
    if (sep <= 0) continue
    const key = line.slice(0, sep).trim()
    const value = line.slice(sep + 1).trim()
    if (key && value) raw.set(key, value)
  }

  const os = token(raw.get("os"))
  if (os !== undefined) result.os = os
  const arch = token(raw.get("arch"))
  if (arch !== undefined) result.arch = arch
  // A home directory is an absolute path, so it may legitimately contain "/".
  const homeRaw = raw.get("home")
  if (homeRaw !== undefined) {
    const trimmed = homeRaw.trim()
    if (trimmed.length > 0) result.homeDir = trimmed
  }
  const cores = integer(raw.get("cores"))
  if (cores !== undefined && cores > 0) result.cores = cores
  const load1 = nonNegative(raw.get("load1"))
  if (load1 !== undefined) result.load1 = load1
  const load5 = nonNegative(raw.get("load5"))
  if (load5 !== undefined) result.load5 = load5
  const load15 = nonNegative(raw.get("load15"))
  if (load15 !== undefined) result.load15 = load15
  const memTotal = positive(raw.get("mem_total"))
  if (memTotal !== undefined) result.memTotal = memTotal
  const memUsed = nonNegative(raw.get("mem_used"))
  if (memUsed !== undefined) result.memUsed = memUsed
  const memAvail = nonNegative(raw.get("mem_avail"))
  if (memAvail !== undefined) result.memAvail = memAvail
  const uptime = nonNegative(raw.get("uptime"))
  if (uptime !== undefined) result.uptime = uptime
  const cpuActive = integer(raw.get("cpu_active"))
  if (cpuActive !== undefined) result.cpuActive = cpuActive
  const cpuTotal = integer(raw.get("cpu_total"))
  if (cpuTotal !== undefined) result.cpuTotal = cpuTotal
  const psiSome = nonNegative(raw.get("psi_some"))
  if (psiSome !== undefined) result.psiSome = psiSome
  const psiFull = nonNegative(raw.get("psi_full"))
  if (psiFull !== undefined) result.psiFull = psiFull
  const bootId = token(raw.get("boot_id"))
  if (bootId !== undefined) result.bootId = bootId
  const machineUid = token(raw.get("machine_uid"))
  if (machineUid !== undefined) result.machineUid = machineUid
  const pressure = toPressure(raw.get("pressure"))
  if (pressure !== undefined) result.pressure = pressure
  const cpuPercent = nonNegative(raw.get("cpu_percent"))
  if (cpuPercent !== undefined) result.cpuPercent = Math.min(100, cpuPercent)
  const diskTotal = nonNegative(raw.get("disk_total"))
  if (diskTotal !== undefined) result.diskTotal = diskTotal
  const diskFree = nonNegative(raw.get("disk_free"))
  if (diskFree !== undefined) result.diskFree = diskFree
  const extClaims = integer(raw.get("ext_claims"))
  if (extClaims !== undefined) result.extClaims = extClaims

  if (result.memAvail === undefined && result.memTotal !== undefined && result.memUsed !== undefined) {
    result.memAvail = Math.max(0, result.memTotal - result.memUsed)
  }
  if (result.memUsed === undefined && result.memTotal !== undefined && result.memAvail !== undefined) {
    result.memUsed = Math.max(0, result.memTotal - result.memAvail)
  }
  return result
}

/** A /proc/stat CPU tick sample. `total` is all jiffies, `active` excludes idle+iowait. */
export interface TickBaseline {
  readonly at: number
  readonly active: number
  readonly total: number
}

function validTick(t: TickBaseline): boolean {
  return (
    Number.isFinite(t.at) &&
    Number.isFinite(t.active) &&
    Number.isFinite(t.total) &&
    t.active >= 0 &&
    t.total >= 0
  )
}

/**
 * CPU busy percentage between two tick baselines. Returns undefined when the
 * baseline is missing, stale, from the future, or shows a reboot/wrap.
 */
export function cpuPercent(prev: TickBaseline | undefined, cur: TickBaseline): number | undefined {
  if (!prev || !validTick(prev) || !validTick(cur)) return undefined
  const elapsed = cur.at - prev.at
  if (elapsed <= 0 || elapsed > MAX_BASELINE_AGE_MS) return undefined
  // A shrinking total or active counter means the box rebooted or the counter wrapped.
  if (cur.total <= prev.total || cur.active < prev.active) return undefined
  const total = cur.total - prev.total
  const active = cur.active - prev.active
  if (total <= 0) return undefined
  return Math.min(100, Math.max(0, (active / total) * 100))
}

/** One git checkout found by Tier B. `dirty`/`is_worktree` are 0 or 1 flags. */
export interface TierBEntry {
  path: string
  common_git_dir: string | null
  repo_slug: string
  remote_url: string | null
  branch: string | null
  head_sha: string | null
  dirty: number
  dirty_count: number
  is_worktree: number
}

function fallbackSlug(path: string): string {
  return basename(path.replace(/\/+$/, "")).toLowerCase()
}

/** Parse Tier B REPO records, deduplicating by absolute path (first record wins). */
export function parseTierB(text: string): TierBEntry[] {
  const entries: TierBEntry[] = []
  if (typeof text !== "string" || text.length === 0) return entries

  const seen = new Set<string>()
  for (const line of text.split(/\r\n|\r|\n/)) {
    if (!line.startsWith("REPO\t")) continue
    const fields = line.split("\t")
    // REPO + path + common + origin + branch + head + dirty + count + is_worktree
    if (fields.length < 9) continue
    const path = fields[1].trim()
    if (!path || seen.has(path)) continue
    seen.add(path)

    const common = fields[2].trim()
    const remote = fields[3].trim()
    const branch = fields[4].trim()
    const head = fields[5].trim()
    const dirty = fields[6].trim() === "1" ? 1 : 0
    const count = integer(fields[7])
    const isWorktree = fields[8].trim() === "1" ? 1 : 0
    const slug = remote ? normalizeRepoSlug(remote) || fallbackSlug(path) : fallbackSlug(path)

    entries.push({
      path,
      common_git_dir: common || null,
      repo_slug: slug,
      remote_url: remote || null,
      branch: branch && branch !== "HEAD" ? branch : null,
      head_sha: head && head !== "UNBORN" ? head : null,
      dirty,
      dirty_count: count ?? 0,
      is_worktree: isWorktree,
    })
  }
  return entries
}

/** Quote one path for POSIX sh, single-quoting so no character can expand. */
function shellSingleQuote(value: string): string {
  return `'${value.replace(/'/g, "'\\''")}'`
}

/** Quote a root/path and expand a leading "~/" to the target shell's $HOME. */
function shellPath(raw: string): string {
  if (raw === "~") return '"$HOME"'
  if (raw.startsWith("~/")) return `"$HOME/"${shellSingleQuote(raw.slice(2))}`
  return shellSingleQuote(raw)
}

/**
 * Build the Tier B script.
 *
 * Scans depth 1..2 under each root (or exactly one checkout when targetPath is
 * given, for a fast on-task-exit refresh). Emits tab-separated REPO records:
 * path, common git dir, origin URL, branch, HEAD, dirty flag, dirty count,
 * worktree flag. All git calls run with GIT_OPTIONAL_LOCKS=0 and `-uno` status
 * so a scan never waits on .git/index.lock or walks a giant untracked tree.
 */
export function buildTierBScript(roots: readonly string[], targetPath?: string): string {
  const target = typeof targetPath === "string" ? targetPath.trim() : ""
  let calls: string
  if (target) {
    calls = `emit_repo ${shellPath(target)}`
  } else {
    const list = (Array.isArray(roots) ? roots : [])
      .map((root) => (typeof root === "string" ? root.trim() : ""))
      .filter((root) => root.length > 0)
    const scan = list.length > 0 ? list : ["~/projects"]
    calls = scan.map((root) => `scan_root ${shellPath(root)}`).join("\n")
  }

  return `#!/bin/sh
# Read-only checkout scan. Prints REPO<TAB>path<TAB>common<TAB>origin<TAB>branch<TAB>head<TAB>dirty<TAB>count<TAB>worktree
REPO_COUNT=0

emit_repo() {
  [ "$REPO_COUNT" -ge ${MAX_REPOS} ] && return 0
  r_dir=$1
  [ -d "$r_dir" ] || return 0
  r_top=$(GIT_OPTIONAL_LOCKS=0 git -C "$r_dir" rev-parse --show-toplevel 2>/dev/null)
  [ -n "$r_top" ] || return 0
  r_top=$(cd "$r_top" 2>/dev/null && pwd -P) || return 0
  r_common=$(GIT_OPTIONAL_LOCKS=0 git -C "$r_top" rev-parse --git-common-dir 2>/dev/null)
  case "$r_common" in
    "") : ;;
    /*) : ;;
    *) r_common=$(cd "$r_top/$r_common" 2>/dev/null && pwd -P || echo "$r_common") ;;
  esac
  r_gitdir=$(GIT_OPTIONAL_LOCKS=0 git -C "$r_top" rev-parse --absolute-git-dir 2>/dev/null)
  r_is_wt=0
  if [ -n "$r_gitdir" ] && [ "$r_gitdir" != "$r_common" ]; then
    r_is_wt=1
  fi
  r_origin=$(GIT_OPTIONAL_LOCKS=0 git -C "$r_top" config --get remote.origin.url 2>/dev/null | head -n 1)
  r_branch=$(GIT_OPTIONAL_LOCKS=0 git -C "$r_top" rev-parse --abbrev-ref HEAD 2>/dev/null)
  [ "$r_branch" = "HEAD" ] && r_branch=""
  r_head=$(GIT_OPTIONAL_LOCKS=0 git -C "$r_top" rev-parse --verify --quiet HEAD 2>/dev/null)
  [ -n "$r_head" ] || r_head=UNBORN
  r_status=$(GIT_OPTIONAL_LOCKS=0 git -C "$r_top" status --porcelain=v1 -uno 2>/dev/null)
  r_count=0
  if [ -n "$r_status" ]; then
    r_count=$(printf '%s\\n' "$r_status" | wc -l | tr -d '[:space:]')
  fi
  r_dirty=0
  [ "$r_count" -gt 0 ] 2>/dev/null && r_dirty=1
  printf 'REPO\\t%s\\t%s\\t%s\\t%s\\t%s\\t%s\\t%s\\t%s\\n' "$r_top" "$r_common" "$r_origin" "$r_branch" "$r_head" "$r_dirty" "$r_count" "$r_is_wt"
  REPO_COUNT=$((REPO_COUNT + 1))
}

scan_root() {
  root=$1
  [ -d "$root" ] || return 0
  if [ -e "$root/.git" ]; then
    emit_repo "$root"
    return 0
  fi
  for d1 in "$root"/*; do
    [ "$REPO_COUNT" -ge ${MAX_REPOS} ] && return 0
    [ -d "$d1" ] || continue
    case "$d1" in
      */node_modules|*/target|*/.cache|*/dist|*/.git) continue ;;
    esac
    if [ -e "$d1/.git" ]; then
      emit_repo "$d1"
      continue
    fi
    for d2 in "$d1"/*; do
      [ "$REPO_COUNT" -ge ${MAX_REPOS} ] && return 0
      [ -d "$d2" ] || continue
      case "$d2" in
        */node_modules|*/target|*/.cache|*/dist|*/.git) continue ;;
      esac
      if [ -e "$d2/.git" ]; then
        emit_repo "$d2"
      fi
    done
  done
}

${calls}
`
}