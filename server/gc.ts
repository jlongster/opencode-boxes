/**
 * Managed worktree garbage collection.
 *
 * Two POSIX sh scripts do the filesystem and git work on the box (so the same
 * code runs locally and over SSH), and pure TypeScript functions parse their
 * output and decide what is safe to delete. The decision layer is deliberately
 * conservative:
 *
 * - Active locks, active `tsk_` tasks and processes whose cwd is inside a
 *   worktree are never removed, not even with `force`.
 * - A worktree whose HEAD is the task's target commit (the bundle the task was
 *   built from) is not "unpushed" even though that commit may not be reachable
 *   from any ref in the primary clone.
 * - Dirty or unpushed worktrees get a long grace period (72 h by default).
 * - While disk is plentiful one clean worktree per repo is kept warm.
 * - Removal is atomic: rename to `<path>.gc.<pid>` inside `zz_worktrees` first,
 *   then recursively chmod and delete, so a crash never leaves a half-deleted
 *   checkout that still looks managed.
 */

import {
  commitMatches,
  GC_DIRTY_TTL_MS,
  GC_RELEASE_COOLDOWN_MS,
  GC_TTL_MS,
  GC_WARM_KEEP_DISK_BYTES,
  normalizeRepoSlug,
  taskIdFromWorktreePath,
} from "./types.ts"
import type { CheckoutRow, CleanCandidate, CleanSkipReason, TaskStatus } from "./types.ts"

/** One directory found under `<root>/zz_worktrees`, as reported by the scan script. */
export interface ScannedWorktree {
  path: string
  mtimeMs: number
  hasGitFile: boolean
  commonGitDir: string | null
  headSha: string | null
  dirty: boolean
  inUseByProcess: boolean
  headInCommonRefs: boolean
}

/** Folders that were renamed aside by a previous GC run and left behind. */
const STALE_GC_DIR_MIN_AGE_SEC = 600

/** Quote one string for POSIX sh, single-quoting so no character can expand. */
function shellSingleQuote(value: string): string {
  return `'${value.replace(/'/g, "'\\''")}'`
}

/** Quote a root/path and expand a leading "~/" to the target shell's $HOME. */
function shellPath(raw: string): string {
  const value = typeof raw === "string" ? raw : ""
  if (value === "~") return '"$HOME"'
  if (value.startsWith("~/")) return `"$HOME/"${shellSingleQuote(value.slice(2))}`
  return shellSingleQuote(value)
}

function shellWordList(values: readonly string[] | undefined): string {
  const words = (Array.isArray(values) ? values : [])
    .filter((value): value is string => typeof value === "string" && value.length > 0)
    .map(shellPath)
  return words.length > 0 ? words.join(" ") : "''"
}

function uniqueStrings(values: readonly string[] | undefined): string[] {
  const out: string[] = []
  const seen = new Set<string>()
  for (const value of Array.isArray(values) ? values : []) {
    if (typeof value !== "string" || value.length === 0 || seen.has(value)) continue
    seen.add(value)
    out.push(value)
  }
  return out
}

/**
 * Read-only scan of `<projectsRoot>/zz_worktrees`.
 *
 * Prints one `DISK` record, one `WT_ROOT` record and one `WT` record per direct
 * child. Every path is resolved through `pwd -P` and must remain inside the
 * managed root, so a symlink pointing at `$HOME` (or at another repo) can never
 * be mistaken for a managed worktree. Git runs with `GIT_OPTIONAL_LOCKS=0` and
 * `status --porcelain` without `-uno`, so untracked sources count as dirty but
 * gitignored `target/` and `node_modules/` trees do not.
 */
export function buildWorktreeListScript(projectsRoot: string): string {
  return String.raw`#!/bin/sh
# Read-only managed worktree scan. Never mutates anything.
root=${shellPath(projectsRoot)}
root_real=$(cd "$root" 2>/dev/null && pwd -P)
disk_free=$(df -Pk "$HOME" 2>/dev/null | awk 'NR == 2 { printf "%.0f", $4 * 1024 }')
[ -n "$disk_free" ] || disk_free=0
printf 'DISK\t%s\n' "$disk_free"
if [ -z "$root_real" ]; then
  exit 0
fi
wt_root="$root_real/zz_worktrees"
printf 'WT_ROOT\t%s\n' "$wt_root"
[ -d "$wt_root" ] || exit 0
os=$(uname -s 2>/dev/null)

for d in "$wt_root"/*; do
  [ -d "$d" ] || continue
  case "$d" in
    *.gc.*) continue ;;
  esac
  p=$(cd "$d" 2>/dev/null && pwd -P) || continue
  case "$p" in
    "$wt_root"/*) : ;;
    *) continue ;;
  esac

  mtime=$(stat -c %Y "$p" 2>/dev/null)
  if [ -z "$mtime" ]; then
    mtime=$(stat -f %m "$p" 2>/dev/null)
  fi
  case "$mtime" in
    ''|*[!0-9]*) mtime=0 ;;
  esac

  has_git=0
  [ -f "$p/.git" ] && has_git=1

  in_use_proc=0
  if [ "$os" = "Linux" ]; then
    for cwd in /proc/[0-9]*/cwd; do
      [ -L "$cwd" ] || continue
      target=$(readlink "$cwd" 2>/dev/null) || continue
      case "$target" in
        "$p"|"$p"/*) in_use_proc=1; break ;;
      esac
    done
  fi

  common=""
  head=""
  dirty=0
  in_refs=0
  if [ "$has_git" = "1" ]; then
    common=$(GIT_OPTIONAL_LOCKS=0 git -C "$p" rev-parse --git-common-dir 2>/dev/null)
    if [ -n "$common" ]; then
      case "$common" in
        /*) : ;;
        *) common="$p/$common" ;;
      esac
      common=$(cd "$common" 2>/dev/null && pwd -P) || common=""
    fi
    head=$(GIT_OPTIONAL_LOCKS=0 git -C "$p" rev-parse --verify --quiet HEAD 2>/dev/null)
    status=$(GIT_OPTIONAL_LOCKS=0 git -C "$p" status --porcelain 2>/dev/null)
    [ -n "$status" ] && dirty=1
    if [ -n "$head" ] && [ -n "$common" ]; then
      branch=$(GIT_OPTIONAL_LOCKS=0 git -C "$p" rev-parse --abbrev-ref HEAD 2>/dev/null)
      refs=$(GIT_OPTIONAL_LOCKS=0 git --git-dir="$common" for-each-ref --format='%(refname)' refs/remotes refs/tags refs/heads 2>/dev/null)
      for ref in $refs; do
        if [ -n "$branch" ] && [ "$ref" = "refs/heads/$branch" ]; then
          continue
        fi
        if GIT_OPTIONAL_LOCKS=0 git --git-dir="$common" merge-base --is-ancestor "$head" "$ref^{commit}" 2>/dev/null; then
          in_refs=1
          break
        fi
      done
    fi
  fi

  printf 'WT\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$p" "$mtime" "$has_git" "$common" "$head" "$dirty" "$in_use_proc" "$in_refs"
done
`
}

const NUMERIC = /^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$/

function numeric(raw: string | undefined): number | null {
  if (typeof raw !== "string") return null
  const value = raw.trim()
  if (value.length === 0 || !NUMERIC.test(value)) return null
  const parsed = Number(value)
  return Number.isFinite(parsed) ? parsed : null
}

/** Parse the scan script's output. Pure: garbage in gives empty/null fields. */
export function parseWorktreeList(text: string): {
  wtRoot: string | null
  diskFreeBytes: number | null
  entries: ScannedWorktree[]
} {
  const result: {
    wtRoot: string | null
    diskFreeBytes: number | null
    entries: ScannedWorktree[]
  } = { wtRoot: null, diskFreeBytes: null, entries: [] }
  if (typeof text !== "string" || text.length === 0) return result

  const seen = new Set<string>()
  for (const line of text.split(/\r\n|\r|\n/)) {
    if (line.startsWith("DISK\t")) {
      const value = numeric(line.slice("DISK\t".length))
      if (value !== null) result.diskFreeBytes = value
      continue
    }
    if (line.startsWith("WT_ROOT\t")) {
      const value = line.slice("WT_ROOT\t".length).trim()
      result.wtRoot = value.length > 0 ? value : null
      continue
    }
    if (!line.startsWith("WT\t")) continue

    const fields = line.split("\t")
    if (fields.length < 9) continue
    const path = fields[1].trim()
    if (path.length === 0 || seen.has(path)) continue
    seen.add(path)

    const mtimeSec = numeric(fields[2]) ?? 0
    result.entries.push({
      path,
      mtimeMs: Math.round(mtimeSec * 1000),
      hasGitFile: fields[3].trim() === "1",
      commonGitDir: fields[4].trim() || null,
      headSha: fields[5].trim() || null,
      dirty: fields[6].trim() === "1",
      inUseByProcess: fields[7].trim() === "1",
      headInCommonRefs: fields[8].trim() === "1",
    })
  }
  return result
}

/**
 * Remove the given managed worktrees.
 *
 * Each candidate is re-verified right before deletion: its real path must sit
 * inside `$wt_root/` and no process may currently have it as its cwd (or a
 * subdirectory of it, which is what `cargo`/`bun` do). Removal renames first so
 * the operation is atomic, then chmods the tree writable and deletes it.
 * Leftover `*.gc.*` directories from crashed runs older than 10 minutes are
 * swept, and the shared git dirs are pruned afterwards.
 */
export function buildWorktreeRemoveScript(
  projectsRoot: string,
  paths: readonly string[],
  commonDirs: readonly string[],
  opts?: { evictCaches?: boolean },
): string {
  const targets = shellWordList(paths)
  const commons = shellWordList(uniqueStrings(commonDirs))
  const evict = opts?.evictCaches === true ? "1" : "0"

  return String.raw`#!/bin/sh
# Mutating: remove managed worktrees, but only those still inside zz_worktrees.
root=${shellPath(projectsRoot)}
root_real=$(cd "$root" 2>/dev/null && pwd -P)
disk_before=$(df -Pk "$HOME" 2>/dev/null | awk 'NR == 2 { printf "%.0f", $4 * 1024 }')
[ -n "$disk_before" ] || disk_before=0
printf 'DISK_BEFORE\t%s\n' "$disk_before"

if [ -n "$root_real" ]; then
  wt_root="$root_real/zz_worktrees"
  if [ -d "$wt_root" ]; then
    now=$(date +%s 2>/dev/null)
    case "$now" in
      ''|*[!0-9]*) now=0 ;;
    esac

    # Sweep leftovers from a previous GC that crashed between rename and delete.
    for d in "$wt_root"/*.gc.*; do
      [ -L "$d" ] && continue
      [ -d "$d" ] || continue
      m=$(stat -c %Y "$d" 2>/dev/null)
      if [ -z "$m" ]; then
        m=$(stat -f %m "$d" 2>/dev/null)
      fi
      case "$m" in
        ''|*[!0-9]*) continue ;;
      esac
      if [ $((now - m)) -ge ${STALE_GC_DIR_MIN_AGE_SEC} ]; then
        chmod -R u+w "$d" 2>/dev/null || true
        rm -rf "$d"
      fi
    done

    for target in ${targets}; do
      p=$(cd "$target" 2>/dev/null && pwd -P)
      [ -n "$p" ] || continue
      case "$p" in
        "$wt_root"/*) : ;;
        *) printf 'SKIP_OUTSIDE\t%s\n' "$target"; continue ;;
      esac

      in_use=0
      for cwd in /proc/[0-9]*/cwd; do
        [ -L "$cwd" ] || continue
        t=$(readlink "$cwd" 2>/dev/null) || continue
        case "$t" in
          "$p"|"$p"/*) in_use=1; break ;;
        esac
      done
      if [ "$in_use" = "1" ]; then
        printf 'SKIP_PROC\t%s\n' "$p"
        continue
      fi

      tmp="$p.gc.$$"
      if mv "$p" "$tmp" 2>/dev/null; then
        chmod -R u+w "$tmp" 2>/dev/null || true
        rm -rf "$tmp"
        printf 'REMOVED\t%s\n' "$p"
      fi
    done
  fi
fi

for common in ${commons}; do
  [ -n "$common" ] || continue
  GIT_OPTIONAL_LOCKS=0 git --git-dir="$common" worktree prune 2>/dev/null || true
done

if [ "${evict}" = "1" ]; then
  rm -rf "$HOME/.bun/install/cache" 2>/dev/null || true
  rm -rf "$HOME/.cargo/registry/cache" 2>/dev/null || true
  find /tmp -maxdepth 1 -name '*.bundle' -mmin +60 -delete 2>/dev/null || true
  printf 'CACHES_EVICTED\t1\n'
fi

disk_after=$(df -Pk "$HOME" 2>/dev/null | awk 'NR == 2 { printf "%.0f", $4 * 1024 }')
[ -n "$disk_after" ] || disk_after=0
printf 'DISK_AFTER\t%s\n' "$disk_after"
`
}

/** Parse the remove script's output. Pure: garbage in gives empty/null fields. */
export function parseWorktreeRemoveOutput(text: string): {
  removed: string[]
  skippedProc: string[]
  cachesEvicted: boolean
  diskFreeBefore: number | null
  diskFreeAfter: number | null
  bytesReclaimed: number | null
} {
  const removed: string[] = []
  const skippedProc: string[] = []
  let cachesEvicted = false
  let diskFreeBefore: number | null = null
  let diskFreeAfter: number | null = null

  if (typeof text === "string" && text.length > 0) {
    const seenRemoved = new Set<string>()
    const seenSkipped = new Set<string>()
    for (const line of text.split(/\r\n|\r|\n/)) {
      if (line.startsWith("DISK_BEFORE\t")) {
        const value = numeric(line.slice("DISK_BEFORE\t".length))
        if (value !== null) diskFreeBefore = value
      } else if (line.startsWith("DISK_AFTER\t")) {
        const value = numeric(line.slice("DISK_AFTER\t".length))
        if (value !== null) diskFreeAfter = value
      } else if (line.startsWith("REMOVED\t")) {
        const value = line.slice("REMOVED\t".length).trim()
        if (value.length > 0 && !seenRemoved.has(value)) {
          seenRemoved.add(value)
          removed.push(value)
        }
      } else if (line.startsWith("SKIP_PROC\t")) {
        const value = line.slice("SKIP_PROC\t".length).trim()
        if (value.length > 0 && !seenSkipped.has(value)) {
          seenSkipped.add(value)
          skippedProc.push(value)
        }
      } else if (line.trim() === "CACHES_EVICTED\t1") {
        cachesEvicted = true
      }
    }
  }

  const bytesReclaimed =
    diskFreeBefore !== null && diskFreeAfter !== null
      ? Math.max(0, diskFreeAfter - diskFreeBefore)
      : null

  return { removed, skippedProc, cachesEvicted, diskFreeBefore, diskFreeAfter, bytesReclaimed }
}

function stripTrailingSlashes(value: string): string {
  if (value === "/") return "/"
  const trimmed = value.replace(/\/+$/, "")
  return trimmed.length > 0 ? trimmed : "/"
}

function derivedRepoSlug(path: string): string | null {
  const base = path.replace(/\/+$/, "").split("/").pop() ?? ""
  if (base.length === 0) return null
  const marker = base.indexOf("--tsk_")
  const prefix = marker >= 0 ? base.slice(0, marker) : base
  const slug = prefix.replace(/__/g, "/").replace(/^\/+|\/+$/g, "")
  return slug.length > 0 ? slug.toLowerCase() : null
}

function finiteOr(value: unknown, fallback: number): number {
  return typeof value === "number" && Number.isFinite(value) ? Math.max(0, value) : fallback
}

function finiteOrZero(value: number | null | undefined): number {
  return typeof value === "number" && Number.isFinite(value) && value > 0 ? value : 0
}

interface PendingCandidate {
  entry: ScannedWorktree
  repoSlug: string | null
  taskId: string | null
  ageMs: number
  lastUsedMs: number
  dirty: boolean
  unpushed: boolean
  reason: CleanSkipReason | null
}

/**
 * Decide which scanned worktrees may be deleted.
 *
 * The filesystem scan is the source of truth; checkout rows and task metadata
 * only refine timestamps, repo identity and target commits. Returns every
 * considered entry as a `CleanCandidate` (removals and skips with a reason),
 * the entries to remove ordered oldest-use first, and the shared git dirs that
 * must be pruned after removal.
 */
export function planBoxClean(input: {
  wtRoot: string | null
  entries: readonly ScannedWorktree[]
  checkoutsByPath: ReadonlyMap<string, CheckoutRow>
  activeLockedPaths: ReadonlySet<string>
  activeTaskIds: ReadonlySet<string>
  taskMetaByPath: ReadonlyMap<
    string,
    { taskId: string; targetCommit: string | null; status: TaskStatus; endedAtMs: number | null }
  >
  diskFreeBytes: number | null
  nowMs: number
  repoFilter?: string
  olderThanMs?: number
  dirtyTtlMs?: number
  force?: boolean
  lowDisk?: boolean
}): {
  toRemove: ScannedWorktree[]
  items: CleanCandidate[]
  commonDirs: string[]
} {
  const nowMs = Number.isFinite(input.nowMs) ? input.nowMs : 0
  const entries = Array.isArray(input.entries) ? input.entries : []
  const rawRoot = typeof input.wtRoot === "string" ? input.wtRoot.trim() : ""
  const wtRoot = rawRoot.length > 0 ? stripTrailingSlashes(rawRoot) : null
  const rootPrefix = wtRoot === null ? null : wtRoot === "/" ? "/" : wtRoot + "/"

  const force = input.force === true
  const lowDisk = input.lowDisk === true
  const olderThanMs = finiteOr(input.olderThanMs, GC_TTL_MS)
  const dirtyTtlMs = finiteOr(input.dirtyTtlMs, GC_DIRTY_TTL_MS)

  const rawFilter = typeof input.repoFilter === "string" ? input.repoFilter.trim() : ""
  const repoFilter = rawFilter.length > 0 ? normalizeRepoSlug(rawFilter) : null

  const warmKeepEnabled =
    !lowDisk &&
    !force &&
    typeof input.diskFreeBytes === "number" &&
    Number.isFinite(input.diskFreeBytes) &&
    input.diskFreeBytes >= GC_WARM_KEEP_DISK_BYTES

  const pending: PendingCandidate[] = []

  for (const entry of entries) {
    if (!entry || typeof entry.path !== "string" || entry.path.length === 0) continue

    const checkout = input.checkoutsByPath.get(entry.path)
    const meta = input.taskMetaByPath.get(entry.path)
    const taskId = taskIdFromWorktreePath(entry.path) ?? meta?.taskId ?? null
    const repoSlug =
      checkout && checkout.repo_slug
        ? normalizeRepoSlug(checkout.repo_slug) || derivedRepoSlug(entry.path)
        : derivedRepoSlug(entry.path)

    const lastUsedMs = Math.max(
      finiteOrZero(checkout?.last_used_at_ms),
      finiteOrZero(meta?.endedAtMs),
      finiteOrZero(entry.mtimeMs),
    )
    const ageMs = Math.max(0, nowMs - lastUsedMs)

    let unpushed = false
    if (entry.hasGitFile && entry.headSha) {
      const target = typeof meta?.targetCommit === "string" ? meta.targetCommit : null
      if (target !== null && commitMatches(entry.headSha, target)) {
        // The exact bundle commit this task was built from: reachable via the
        // bundle refs on the consumer, not necessarily in the primary clone.
        unpushed = false
      } else if (entry.headInCommonRefs) {
        unpushed = false
      } else {
        unpushed = true
      }
    }

    let reason: CleanSkipReason | null = null
    if (rootPrefix === null || !entry.path.startsWith(rootPrefix)) {
      reason = "outside_managed_root"
    } else if (repoFilter !== null && repoSlug !== repoFilter) {
      reason = "repo_filter"
    } else if (input.activeLockedPaths.has(entry.path)) {
      // Never bypassable, not even by force.
      reason = "active_lock"
    } else if (taskId !== null && input.activeTaskIds.has(taskId)) {
      reason = "active_task_id"
    } else if (entry.inUseByProcess) {
      reason = "active_process"
    } else {
      const orphaned = !entry.hasGitFile
      const graceMs = orphaned
        ? GC_RELEASE_COOLDOWN_MS
        : lowDisk
          ? GC_RELEASE_COOLDOWN_MS
          : olderThanMs
      if (!force && ageMs < graceMs) {
        reason = "within_grace"
      } else if ((entry.dirty || unpushed) && !force && ageMs < dirtyTtlMs) {
        reason = entry.dirty ? "dirty" : "unpushed"
      }
    }

    pending.push({
      entry,
      repoSlug,
      taskId,
      ageMs,
      lastUsedMs,
      dirty: entry.dirty,
      unpushed,
      reason,
    })
  }

  // Keep the freshest clean worktree per repo while disk is plentiful.
  if (warmKeepEnabled) {
    const keep = new Map<string, PendingCandidate>()
    for (const candidate of pending) {
      if (candidate.reason !== null || candidate.repoSlug === null) continue
      if (!candidate.entry.hasGitFile || candidate.dirty || candidate.unpushed) continue
      const current = keep.get(candidate.repoSlug)
      if (!current || candidate.lastUsedMs > current.lastUsedMs) {
        keep.set(candidate.repoSlug, candidate)
      }
    }
    for (const candidate of pending) {
      if (candidate.reason !== null || candidate.repoSlug === null) continue
      if (keep.get(candidate.repoSlug) === candidate) candidate.reason = "warm_keep"
    }
  }

  const removable = pending.filter((candidate) => candidate.reason === null)
  removable.sort(
    (a, b) => a.lastUsedMs - b.lastUsedMs || a.entry.path.localeCompare(b.entry.path),
  )

  const commonDirs: string[] = []
  const seenCommon = new Set<string>()
  for (const candidate of removable) {
    const common = candidate.entry.commonGitDir?.trim()
    if (!common || seenCommon.has(common)) continue
    seenCommon.add(common)
    commonDirs.push(common)
  }

  const items: CleanCandidate[] = pending.map((candidate) => ({
    path: candidate.entry.path,
    repo_slug: candidate.repoSlug,
    task_id: candidate.taskId,
    action: candidate.reason === null ? "remove" : "skip",
    ...(candidate.reason === null ? {} : { reason: candidate.reason }),
    age_ms: candidate.ageMs,
    dirty: candidate.dirty,
    unpushed: candidate.unpushed,
  }))

  return { toRemove: removable.map((candidate) => candidate.entry), items, commonDirs }
}