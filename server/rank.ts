/**
 * Pure, deterministic, zero-I/O box placement ranker.
 *
 * The ranker answers one question: which box gets this task fastest without
 * clobbering anyone else's checkout? It does that in strict tiers, encoded as a
 * 15-element lexicographic sort key (lower wins):
 *
 *   1. admissible (hard gates: slots, RAM reserve, PSI, disk, load ceiling)
 *   2. size fallback penalty (a small request only falls back to a large box)
 *   3. active exclusive tasks, heavy-load band
 *   4. active readonly tasks
 *   5. multi-repo commit coverage, cumulative C4 >= C3 >= C2 >= C1
 *   6. effective normalized load, cpu%, free RAM, free disk
 *   7. transport preference (ssh last), then box id for a total order
 *
 * Nothing here touches the network, the filesystem or the clock: "now" comes
 * from the request so results are reproducible in tests.
 */
import {
  classifyBoxSize,
  commitMatches,
  DEFAULT_RAM_RESERVE_RATIO,
  defaultLoadCeiling,
  defaultSlots,
  HEAVY_LOAD_RATIO,
  isLongTaskRequest,
  isMasterBox,
  LARGE_REQ_CORES_THRESHOLD,
  LARGE_REQ_RAM_MB_THRESHOLD,
  MIN_DISK_FREE_BYTES,
  MIN_RAM_RESERVE_BYTES,
  normalizeRepoSlug,
  resolveRequestSize,
  STALE_AFTER_MS,
} from "./types.ts"
import type {
  BoxCandidate,
  BoxRow,
  BoxSize,
  CheckoutRow,
  ExcludedBox,
  LoadSample,
  PickRequest,
  RankedBox,
  RankResult,
  RepoMatchDetail,
  RepoRequirement,
  SortKey,
  TaskMode,
  TaskRow,
} from "./types.ts"

/** Re-exported for callers that imported it from the ranker. */
export { isMasterBox } from "./types.ts"

/** Tasks younger than this already contribute to effective load even if load1 lags. */
const ANTI_HERD_MS = 60_000

function normalizeOs(os: string | null | undefined): string {
  const s = (os ?? "").trim().toLowerCase()
  // macOS reports both spellings; they are the same target for placement.
  return s === "macos" ? "darwin" : s
}

function normalizeArch(arch: string | null | undefined): string {
  const s = (arch ?? "").trim().toLowerCase()
  if (s === "aarch64") return "arm64"
  if (s === "x86_64") return "x64"
  return s
}

/**
 * Multi-repo commit affinity s(b, r) in {4, 3, 2, 1, 0} for one repository
 * requirement against one box. Pure: only the checkouts and lock-holding tasks
 * given are considered.
 */
export function scoreRepoOnBox(
  req: RepoRequirement,
  taskMode: TaskMode,
  callerSession: string | undefined,
  checkouts: readonly CheckoutRow[],
  activeTasks: readonly TaskRow[],
): RepoMatchDetail {
  const repoSlug = normalizeRepoSlug(req.repo)
  const reqMode = req.mode ?? taskMode
  const reqCommit = req.commit?.trim().toLowerCase() || null
  const reqBranch = req.branch?.trim() || null

  const target = checkouts.filter((c) => normalizeRepoSlug(c.repo_slug) === repoSlug)

  let best: RepoMatchDetail | null = null
  for (const c of target) {
    // An unborn branch has no commit to reuse: a worktree there saves nothing.
    if (!c.head_sha || c.head_sha.toUpperCase() === "UNBORN") continue

    const conflicted = checkoutConflicted(c, reqMode, reqCommit, reqBranch, callerSession, activeTasks)
    const head = c.head_sha.toLowerCase()
    const branch = c.branch?.trim() || null
    const exact = reqCommit ? commitMatches(head, reqCommit) : reqBranch ? branch === reqBranch : true
    const dirty = c.dirty === 1

    let score: 0 | 1 | 2 | 3 | 4
    let tier: RepoMatchDetail["tier"]
    if (!conflicted && exact) {
      if (dirty) {
        score = 3
        tier = "exact_dirty"
      } else {
        score = 4
        tier = "exact_clean"
      }
    } else if (!conflicted && reqBranch && branch === reqBranch && !dirty) {
      score = 2
      tier = "same_branch"
    } else {
      // A locked/dirty checkout still shares its object store, so a sibling
      // worktree is cheap: degrade 4 -> 1, never 4 -> 0.
      score = 1
      tier = "warm_or_conflicted"
    }

    const detail: RepoMatchDetail = {
      repo: repoSlug,
      score,
      tier,
      checkout_path: c.path,
      common_git_dir: c.common_git_dir,
      head_sha: c.head_sha,
      branch: c.branch,
      dirty,
      conflicted,
      needs_worktree: score === 1,
    }
    if (!best || betterDetail(detail, best)) best = detail
  }

  if (best) return best
  return {
    repo: repoSlug,
    score: 0,
    tier: "missing",
    checkout_path: null,
    common_git_dir: null,
    head_sha: null,
    branch: null,
    dirty: false,
    conflicted: false,
    needs_worktree: false,
  }
}

/** Highest score wins; ties prefer non-conflicted, clean, then the shortest path. */
function betterDetail(a: RepoMatchDetail, b: RepoMatchDetail): boolean {
  if (a.score !== b.score) return a.score > b.score
  if (a.conflicted !== b.conflicted) return !a.conflicted
  if (a.dirty !== b.dirty) return !a.dirty
  return (a.checkout_path?.length ?? 0) < (b.checkout_path?.length ?? 0)
}

/**
 * Whether another task's lock on this exact checkout blocks using it.
 * Readonly locks coexist only when both sides target the same commit/branch.
 */
function checkoutConflicted(
  c: CheckoutRow,
  reqMode: TaskMode,
  reqCommit: string | null,
  reqBranch: string | null,
  callerSession: string | undefined,
  activeTasks: readonly TaskRow[],
): boolean {
  for (const t of activeTasks) {
    for (const tr of t.repos) {
      if (tr.active_lock !== 1 || tr.checkout_path == null || tr.checkout_path !== c.path) continue
      // The lock's own mode decides, not the task-level default: a task can hold
      // one repo exclusively and another readonly.
      if (tr.mode === "exclusive") return true
      if (reqMode === "exclusive") return true
      // Both readonly: only a differing target forces a separate checkout.
      const trCommit = tr.target_commit?.trim().toLowerCase() || null
      const trBranch = tr.target_branch?.trim() || null
      const sameCommit = reqCommit !== null && trCommit !== null && commitMatches(reqCommit, trCommit)
      const sameBranch = reqBranch !== null && trBranch !== null && reqBranch === trBranch
      if (!sameCommit && !sameBranch) return true
    }
  }
  // Never clobber someone else's uncommitted edits with an exclusive task.
  if (c.dirty === 1 && reqMode === "exclusive" && c.owner_session !== callerSession) return true
  return false
}

/** Human-readable hardware for a box: `"4 cores, 7.8 GB"`, using probed total RAM when available. */
export function formatBoxHardware(
  box: Pick<BoxRow, "cores" | "ram_bytes">,
  latest: Pick<LoadSample, "mem_total"> | null,
): string {
  const parts: string[] = []
  const cores = typeof box.cores === "number" && Number.isFinite(box.cores) && box.cores > 0 ? box.cores : null
  if (cores !== null) parts.push(cores + (cores === 1 ? " core" : " cores"))
  const ramBytes = latest?.mem_total ?? box.ram_bytes
  if (typeof ramBytes === "number" && Number.isFinite(ramBytes) && ramBytes > 0) {
    const gb = ramBytes / (1024 * 1024 * 1024)
    const rounded = Math.round(gb * 10) / 10
    // 8 GiB is "8 GB", 15.6 GiB is "15.6 GB".
    parts.push((Number.isInteger(rounded) ? String(rounded) : rounded.toFixed(1)) + " GB")
  }
  return parts.length > 0 ? parts.join(", ") : "unknown hardware"
}

/** Why a request needs a `large` box, e.g. `size: "large", est_cores 8, est_ram_mb 12000`. */
export function describeLargeNeed(request: PickRequest): string {
  const parts: string[] = []
  if (request.size === "large") parts.push('size: "large"')
  if (
    typeof request.est_cores === "number" &&
    Number.isFinite(request.est_cores) &&
    request.est_cores > LARGE_REQ_CORES_THRESHOLD
  ) {
    parts.push("est_cores " + request.est_cores)
  }
  if (
    typeof request.est_ram_mb === "number" &&
    Number.isFinite(request.est_ram_mb) &&
    request.est_ram_mb > LARGE_REQ_RAM_MB_THRESHOLD
  ) {
    parts.push("est_ram_mb " + request.est_ram_mb)
  }
  return parts.length > 0 ? parts.join(", ") : "larger hardware"
}

/**
 * A permanent, non-retryable reason the pinned box can never satisfy this
 * request, or null when it can (or when nothing is pinned). Transient
 * conditions (busy, needs_clean, stale telemetry, reserved capacity) are
 * deliberately NOT reported here: those may clear while a request waits.
 */
export function pinnedUnsatisfiableReason(
  candidates: readonly BoxCandidate[],
  request: PickRequest,
): string | null {
  if (!request.box) return null
  const candidate = candidates.find((c) => c.box.key === request.box)
  if (!candidate) {
    if (request.box === "local") return "local is the master box and is never selectable"
    return request.box + " is not a registered box"
  }
  const box = candidate.box
  if (isMasterBox(box)) return box.key + " is the master box and is never selectable"

  const ramBytes = candidate.latest?.mem_total ?? box.ram_bytes
  const ramMb =
    typeof ramBytes === "number" && Number.isFinite(ramBytes) && ramBytes > 0
      ? ramBytes / (1024 * 1024)
      : null
  const cores = box.cores
  const boxSize = classifyBoxSize(cores, ramBytes)
  const reqSize = resolveRequestSize(request)
  const hw = formatBoxHardware(box, candidate.latest)

  if (reqSize === "large" && boxSize !== "large") {
    return (
      box.key + " is small (" + hw + "); this request needs large (" + describeLargeNeed(request) + ")"
    )
  }
  // The size class is a floor, not a promise: a large box can still be too
  // small for this specific estimate (16 cores on an 8-core box).
  if (
    typeof cores === "number" &&
    cores > 0 &&
    typeof request.est_cores === "number" &&
    request.est_cores > cores
  ) {
    return box.key + " is " + boxSize + " (" + hw + "); this request needs est_cores " + request.est_cores
  }
  if (ramMb !== null && ramMb > 0 && typeof request.est_ram_mb === "number" && request.est_ram_mb > ramMb) {
    return box.key + " is " + boxSize + " (" + hw + "); this request needs est_ram_mb " + request.est_ram_mb
  }
  if (request.os && box.os && normalizeOs(box.os) !== normalizeOs(request.os)) {
    return box.key + " runs " + box.os + "; this request needs os " + request.os
  }
  if (request.arch && box.arch && normalizeArch(box.arch) !== normalizeArch(request.arch)) {
    return box.key + " is " + box.arch + "; this request needs arch " + request.arch
  }
  return null
}

/** Plain-English reason this box cannot be considered at all, or null when it can. */
function exclusionReason(
  candidate: BoxCandidate,
  request: PickRequest,
  nowMs: number,
  taskMode: TaskMode,
): string | null {
  const box = candidate.box
  // Checked before the pin so even an explicit pin cannot select the master.
  if (isMasterBox(box)) return "master box is never selectable"

  const pinned = request.box != null
  if (pinned && box.key !== request.box) return "not pinned box"
  if (box.state !== "active") return "box is " + box.state
  if (box.role === "monitor" && !(pinned && taskMode === "readonly")) return "box is monitor-only"
  // Leftover processes from an expired lease must be cleaned before reuse.
  if (box.needs_clean === 1) {
    return "box needs cleanup" + (box.dirty_reason ? " (" + box.dirty_reason + ")" : "")
  }
  // Size is a hard capability gate: a large request never silently lands on a
  // small box, and a small request only falls back to a large box when no large
  // request is waiting for it.
  const reqSize = resolveRequestSize(request)
  const boxSize = classifyBoxSize(box.cores, candidate.latest?.mem_total ?? box.ram_bytes)
  if (reqSize === "large" && boxSize !== "large") return "box is small (request requires large)"
  if (reqSize === "small" && boxSize === "large" && request.large_waiter_pending === true) {
    return "large box held for waiting large request"
  }
  // A pinned request that outgrows its box's actual hardware can never be
  // satisfied by waiting: exclude it with the real cores/RAM, even when both
  // the box and the request are classified `large`.
  if (pinned) {
    const ramBytes = candidate.latest?.mem_total ?? box.ram_bytes
    const ramMb =
      typeof ramBytes === "number" && Number.isFinite(ramBytes) && ramBytes > 0
        ? ramBytes / (1024 * 1024)
        : null
    if (
      typeof box.cores === "number" &&
      box.cores > 0 &&
      typeof request.est_cores === "number" &&
      request.est_cores > box.cores
    ) {
      return "box is " + boxSize + " (" + formatBoxHardware(box, candidate.latest) + "); requires est_cores " + request.est_cores
    }
    if (ramMb !== null && ramMb > 0 && typeof request.est_ram_mb === "number" && request.est_ram_mb > ramMb) {
      return "box is " + boxSize + " (" + formatBoxHardware(box, candidate.latest) + "); requires est_ram_mb " + request.est_ram_mb
    }
  }
  // Exclusive tasks never share a box, however many cores it has: a second one
  // here would clobber the first one's checkout and its CPU/memory budget.
  // Readonly work may still share with any task, subject to checkout locks.
  if (taskMode === "exclusive" && candidate.activeTasks.some((t) => t.mode === "exclusive")) {
    return "box already has an active exclusive task"
  }
  if (box.last_seen_ms == null || !candidate.latest || nowMs - box.last_seen_ms > STALE_AFTER_MS) {
    return "telemetry stale or missing"
  }

  if (request.os && normalizeOs(box.os) !== normalizeOs(request.os)) {
    return "os mismatch (needs " + request.os + ")"
  }
  if (request.arch && normalizeArch(box.arch) !== normalizeArch(request.arch)) {
    return "arch mismatch (needs " + request.arch + ")"
  }
  if (request.tags && request.tags.length > 0) {
    const have = new Set(box.tags.map((t) => t.toLowerCase()))
    const missing = request.tags.filter((t) => !have.has(t.toLowerCase()))
    if (missing.length > 0) return "missing tags: " + missing.join(", ")
  }
  if (request.need_paired && box.transport !== "paired") return "paired transport required"

  return null
}

function sumRecent(tasks: readonly TaskRow[], nowMs: number, field: "est_cores" | "est_ram_bytes"): number {
  let total = 0
  for (const t of tasks) {
    // Only fresh tasks: once load1 catches up we would double count them.
    if (nowMs - t.created_at_ms < ANTI_HERD_MS) total += t[field]
  }
  return total
}

function formatGiB(bytes: number): string {
  return (bytes / (1024 * 1024 * 1024)).toFixed(1) + " GiB"
}

/** Build the per-box ranked row: metrics, admission gates, coverage, sort key, summary. */
function rankCandidate(
  candidate: BoxCandidate,
  request: PickRequest,
  taskMode: TaskMode,
  nowMs: number,
): RankedBox {
  const box = candidate.box
  // Exclusion already guarantees a sample, but narrow for the type checker.
  const latest = candidate.latest!
  const tasks = candidate.activeTasks
  const boxSize: BoxSize = classifyBoxSize(box.cores, latest.mem_total ?? box.ram_bytes)
  const reqSize: BoxSize = resolveRequestSize(request)
  // A small request only falls back to a large box: rank a free small box first.
  const sizePenalty = reqSize === "small" && boxSize === "large" ? 1 : 0

  const cores = Math.max(1, box.cores ?? 1)
  const maxSlots = box.max_slots ?? defaultSlots(box.cores)
  const loadCeiling = box.load_ceiling ?? defaultLoadCeiling(box.cores)

  const activeExclTasks = tasks.filter((t) => t.mode === "exclusive").length
  const activeRoTasks = tasks.filter((t) => t.mode === "readonly").length
  const extClaims = latest.ext_claims ?? 0
  const usedSlots = activeExclTasks + extClaims

  const committedCores = sumRecent(tasks, nowMs, "est_cores")
  const loadEff = (latest.load1 ?? 0) + committedCores
  const normLoadEff = loadEff / cores

  const committedRam = sumRecent(tasks, nowMs, "est_ram_bytes")
  const ramTotal = latest.mem_total ?? box.ram_bytes ?? 0
  const memAvailRaw =
    latest.mem_avail ?? (ramTotal > 0 && latest.mem_used != null ? Math.max(0, ramTotal - latest.mem_used) : 0)
  const memAvailEff = Math.max(0, memAvailRaw - committedRam)
  const memAvailReported = latest.mem_avail != null

  const diskFree = latest.disk_free ?? 0
  const diskTotal = latest.disk_total ?? box.disk_bytes ?? 0

  const ramReserve =
    ramTotal > 0 ? Math.max(MIN_RAM_RESERVE_BYTES, Math.round(ramTotal * DEFAULT_RAM_RESERVE_RATIO)) : 0
  const estRamBytes = Math.max(0, (request.est_ram_mb ?? 0) * 1024 * 1024)
  const estCores = Math.max(0, request.est_cores ?? (taskMode === "exclusive" ? 1 : 0.25))

  const admission_reasons: string[] = []
  if (taskMode === "exclusive" && usedSlots >= maxSlots) {
    admission_reasons.push("no free slots (" + usedSlots + "/" + maxSlots + " in use)")
  }
  if (ramTotal > 0 && estRamBytes > 0) {
    if (memAvailEff < ramReserve + estRamBytes) {
      admission_reasons.push(
        "RAM tight (" + formatGiB(memAvailEff) + " free, needs " + formatGiB(ramReserve + estRamBytes) + ")",
      )
    }
  } else if (ramTotal > 0 && estRamBytes === 0 && memAvailReported) {
    if (memAvailEff < ramReserve) {
      admission_reasons.push(
        "RAM below reserve (" + formatGiB(memAvailEff) + " free, reserve " + formatGiB(ramReserve) + ")",
      )
    }
  }
  if (latest.psi_some != null && latest.psi_some >= 10) {
    admission_reasons.push("cpu/io pressure some=" + latest.psi_some)
  }
  if (latest.psi_full != null && latest.psi_full >= 2) {
    admission_reasons.push("cpu/io pressure full=" + latest.psi_full)
  }
  if (latest.pressure != null && latest.pressure !== "normal") {
    admission_reasons.push("memory pressure " + latest.pressure)
  }
  if (latest.disk_free != null && diskFree < Math.max(MIN_DISK_FREE_BYTES, Math.round(diskTotal * 0.05))) {
    admission_reasons.push("low disk (" + formatGiB(diskFree) + " free)")
  }
  // Round effective load to whole cores so idle background jitter (e.g. 0.01–0.49 from our own probe)
  // doesn't lock a full-box job (est_cores === cores) out of an otherwise idle worker.
  const roundedLoad = Math.round(loadEff)
  if (loadEff >= loadCeiling || roundedLoad + estCores > loadCeiling) {
    admission_reasons.push(
      loadEff >= loadCeiling
        ? "load " + loadEff.toFixed(2) + " >= ceiling " + loadCeiling
        : "load ~" + roundedLoad + " (" + loadEff.toFixed(2) + ") + " + estCores + " > ceiling " + loadCeiling,
    )
  }
  const admissible = admission_reasons.length === 0

  const reqs = request.repos ?? []
  const repo_matches = reqs.map((r) =>
    scoreRepoOnBox(r, taskMode, request.caller_session, candidate.checkouts, candidate.activeTasks),
  )
  const coverage: [number, number, number, number] = [0, 0, 0, 0]
  for (let i = 0; i < reqs.length; i++) {
    const weight = Math.max(1, Math.round(reqs[i].weight ?? 1))
    const score = repo_matches[i].score
    if (score >= 4) coverage[0] += weight
    if (score >= 3) coverage[1] += weight
    if (score >= 2) coverage[2] += weight
    if (score >= 1) coverage[3] += weight
  }

  const sort_key: SortKey = [
    admissible ? -1 : 0,
    sizePenalty,
    activeExclTasks,
    normLoadEff >= HEAVY_LOAD_RATIO ? 1 : 0,
    activeRoTasks,
    -coverage[0],
    -coverage[1],
    -coverage[2],
    -coverage[3],
    normLoadEff,
    latest.cpu_pct ?? 0,
    -memAvailEff,
    -diskFree,
    box.transport === "ssh" ? 1 : 0,
    box.id,
  ]

  const taskCount = tasks.length
  const exactRepos = repo_matches.filter((m) => m.score >= 3).length
  const repoText =
    repo_matches.length === 0 ? "no repos" : "repos " + exactRepos + "/" + repo_matches.length + " exact"
  const summary =
    (admissible ? "admissible" : "not admissible") +
    " · " +
    taskCount +
    " task" +
    (taskCount === 1 ? "" : "s") +
    " · " +
    repoText +
    " · load " +
    normLoadEff.toFixed(2) +
    "x · " +
    formatGiB(memAvailEff) +
    " free"

  return {
    box_id: box.id,
    box_key: box.key,
    box_name: box.name,
    transport: box.transport,
    size: boxSize,
    admissible,
    admission_reasons,
    active_excl_tasks: activeExclTasks,
    active_ro_tasks: activeRoTasks,
    coverage,
    repo_matches,
    load_eff_per_core: normLoadEff,
    cpu_pct: latest.cpu_pct ?? 0,
    mem_avail_eff_bytes: memAvailEff,
    disk_free_bytes: diskFree,
    sort_key,
    summary,
  }
}

/** Compare two 14-element sort keys left to right. NaN sorts as Infinity. */
export function compareSortKeys(a: SortKey, b: SortKey): number {
  const n = Math.min(a.length, b.length)
  for (let i = 0; i < n; i++) {
    const x = Number.isNaN(a[i]) ? Infinity : a[i]
    const y = Number.isNaN(b[i]) ? Infinity : b[i]
    if (x < y) return -1
    if (x > y) return 1
  }
  return 0
}

/**
 * Free workers split by box size: non-master, active, inside the freshness
 * window, clean, no active exclusive task, and matching the request's static
 * constraints. `request.size` and `request.box` are ignored so both buckets
 * measure real capacity. Per-size reserved capacity is measured with it.
 */
export function countFreeWorkersBySize(
  candidates: readonly BoxCandidate[],
  request: PickRequest,
  nowMs: number = request.now_ms ?? Date.now(),
): { small: number; large: number } {
  const bySize = { small: 0, large: 0 }
  for (const candidate of candidates) {
    const box = candidate.box
    if (isMasterBox(box)) continue
    if (box.state !== "active") continue
    if (box.last_seen_ms == null || nowMs - box.last_seen_ms > STALE_AFTER_MS) continue
    if (box.needs_clean !== 0) continue
    if (candidate.activeTasks.some((t) => t.mode === "exclusive")) continue
    if (request.os && normalizeOs(box.os) !== normalizeOs(request.os)) continue
    if (request.arch && normalizeArch(box.arch) !== normalizeArch(request.arch)) continue
    if (request.need_paired && box.transport !== "paired") continue
    const size = classifyBoxSize(box.cores, candidate.latest?.mem_total ?? box.ram_bytes)
    bySize[size] += 1
  }
  return bySize
}

/**
 * How many workers count as free capacity right now (both sizes together).
 * Reserved capacity is measured with it.
 */
export function countFreeWorkers(
  candidates: readonly BoxCandidate[],
  request: PickRequest,
  nowMs: number = request.now_ms ?? Date.now(),
): number {
  const bySize = countFreeWorkersBySize(candidates, request, nowMs)
  return bySize.small + bySize.large
}

/**
 * Step 0 hard filter, then rank every surviving box by the 7-tier sort key.
 * Busy/loaded boxes are NOT excluded: they remain ranked with admissible=false,
 * so ranked[0] is still the best worker when the whole fleet is busy.
 *
 * Long work additionally respects reserved capacity per box size: when a
 * size's free workers are at or below `reserved_free_boxes`, no long request
 * may take one of that size (it may still fall back to the other size). Short
 * work is never blocked by the reserve, and a pinned box cannot bypass it.
 */
export function rankBoxes(candidates: readonly BoxCandidate[], request: PickRequest): RankResult {
  const nowMs = request.now_ms ?? Date.now()
  const taskMode: TaskMode = request.mode ?? "exclusive"
  const ranked: RankedBox[] = []
  const excluded: ExcludedBox[] = []

  for (const candidate of candidates) {
    const reason = exclusionReason(candidate, request, nowMs, taskMode)
    if (reason !== null) {
      excluded.push({ box_key: candidate.box.key, reason })
      continue
    }
    ranked.push(rankCandidate(candidate, request, taskMode, nowMs))
  }

  ranked.sort((a, b) => compareSortKeys(a.sort_key, b.sort_key))

  const reserved = Math.max(0, Math.floor(request.reserved_free_boxes ?? 0))
  if (reserved > 0 && isLongTaskRequest(request)) {
    // The reserve is per size: a small request blocked from the last free
    // small box may still take a surplus large one, and vice versa.
    const freeBySize = countFreeWorkersBySize(candidates, request, nowMs)
    const kept: RankedBox[] = []
    for (const entry of ranked) {
      const size: BoxSize = entry.size ?? "small"
      if (freeBySize[size] <= reserved) {
        excluded.push({
          box_key: entry.box_key,
          reason: "reserved for short work (" + freeBySize[size] + " free " + size + " <= " + reserved + " reserved)",
        })
      } else {
        kept.push(entry)
      }
    }
    ranked.splice(0, ranked.length, ...kept)
  }

  return { ranked, excluded }
}
