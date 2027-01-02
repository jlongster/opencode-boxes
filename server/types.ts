/** Shared types & constants for the OpenCode Machines server plugin. */

export const TIER_A_INTERVAL_MS = 15_000
export const TIER_B_INTERVAL_MS = 180_000
export const ROLLUP_INTERVAL_MS = 60_000
export const PRUNE_INTERVAL_MS = 3_600_000
export const REAPER_INTERVAL_MS = 5_000

/** A box whose last Tier A probe is older than this is treated as stale (excluded from pick). */
export const STALE_AFTER_MS = 45_000
/**
 * How long the periodic poller may go without a completed Tier A pass before
 * `boxes.list` reports it stalled. Three missed ticks: a single slow probe is
 * normal, a freeze is not.
 */
export const POLL_STALL_AFTER_MS = 3 * TIER_A_INTERVAL_MS
/** Maximum age for a Linux /proc/stat CPU tick baseline. */
export const MAX_BASELINE_AGE_MS = 120_000

/** Raw 15s telemetry retention: 6 hours. */
export const RAW_RETENTION_MS = 6 * 60 * 60 * 1000
/** 1-minute rollup retention: 7 days. */
export const ROLLUP_RETENTION_MS = 7 * 24 * 60 * 60 * 1000
/** Terminal task record retention: 7 days. */
export const TASK_RETENTION_MS = 7 * 24 * 60 * 60 * 1000
/** Default lookback window for queue wait and claim/idle sizing stats (24 hours). */
export const DEFAULT_STATS_WINDOW_MS = 24 * 60 * 60 * 1000
/** Default grace window (15 minutes) kept after a manual pick or after its last shell exits, so multi-command workflows don't lose the box between turns. */
export const DEFAULT_GRACE_SEC = 900
/** @deprecated Alias kept only for internal column defaults. */
export const DEFAULT_TTL_SEC = DEFAULT_GRACE_SEC
/** Bound running shell with no new output AND quiet CPU for this long is flagged hung (lease kept!). */
export const HUNG_AFTER_MS = 15 * 60 * 1000
/**
 * A "running" shell on an online Linux box whose cgroup/process table reports
 * ALIVE=0 is a phantom (the remote process died, the API record did not) once
 * it has been silent for this long past its start / last output growth.
 */
export const PHANTOM_SHELL_GRACE_MS = 60_000
/** CPU% threshold below which a silent shell is considered stuck rather than crunching. */
export const HUNG_MAX_CPU_PCT = 5
/** Load-per-core threshold below which a silent shell is considered stuck when CPU% is absent. */
export const HUNG_MAX_LOAD_PER_CORE = 0.08
/** Default wait window for boxes.run short commands (5 s; 0 = immediate background). */
export const DEFAULT_RUN_WAIT_MS = 5_000
export const MAX_RUN_WAIT_MS = 60_000
/** Output tail bytes returned by boxes.run when a command finishes within wait_ms. */
export const RUN_OUTPUT_TAIL_BYTES = 16 * 1024
/** Default history window returned in snapshots (1 hour = 240 x 15s). */
export const SNAPSHOT_HISTORY_LIMIT = 240
/** Default number of free workers kept for short work (never taken by long tasks). */
export const DEFAULT_RESERVED_FREE_BOXES = 1
/** A task whose estimate is at or above this many minutes counts as long. */
export const DEFAULT_LONG_DURATION_MIN = 15
/** Task kinds that are long by nature. */
export const LONG_TASK_KINDS = new Set(["hunt", "long", "campaign", "fuzz", "soak", "benchmark"])
/** Default wait when `queue: true` is passed without an explicit queue wait (5 minutes). */
export const DEFAULT_QUEUE_WAIT_MS = 300_000
/** Upper bound for a queued pick/run wait (30 minutes). */
export const MAX_QUEUE_WAIT_MS = 1_800_000
/** Default window a detached queue ticket keeps its position after a broker stop or reload (30 seconds). */
export const DEFAULT_QUEUE_RECONNECT_GRACE_MS = 30_000
/** Upper bound for the detached queue ticket reconnect window (5 minutes). */
export const MAX_QUEUE_RECONNECT_GRACE_MS = 300_000
/** Maximum number of detached queue tickets retained in SQLite at once (earliest seq wins). */
export const MAX_DETACHED_WAITS = 500
/** Maximum number of per-(size, session) fairness grant rows retained in SQLite. */
export const MAX_WAIT_GRANT_ROWS = 1_000
/** Retention window for per-(size, session) fairness grant history (7 days). */
export const WAIT_GRANT_RETENTION_MS = TASK_RETENTION_MS
/** Minimum free disk required for Tier 1 admissible status (5 GiB). */
export const MIN_DISK_FREE_BYTES = 5 * 1024 * 1024 * 1024
/** Default reserve RAM headroom kept free on a box (15% of total, min 1.5 GiB). */
export const DEFAULT_RAM_RESERVE_RATIO = 0.15
export const MIN_RAM_RESERVE_BYTES = Math.round(1.5 * 1024 * 1024 * 1024)
/** Unmanaged external load/cores threshold (skulk's 70% rule). */
export const HEAVY_LOAD_RATIO = 0.7

/** Managed ephemeral worktree folder under each scan root (sorts after [a-z] so MAX_REPOS never starves primary clones). */
export const WORKTREE_DIR_NAME = "zz_worktrees"
export const GC_INTERVAL_MS = 60 * 60 * 1000
export const GC_TTL_MS = 6 * 60 * 60 * 1000
export const GC_DIRTY_TTL_MS = 72 * 60 * 60 * 1000
export const GC_RELEASE_COOLDOWN_MS = 10 * 60 * 1000
export const GC_PRESSURE_COOLDOWN_MS = 10 * 60 * 1000
export const GC_LOW_DISK_BYTES = 10 * 1024 * 1024 * 1024
export const GC_TARGET_DISK_BYTES = 15 * 1024 * 1024 * 1024
export const GC_CACHE_EVICT_BYTES = 8 * 1024 * 1024 * 1024
export const GC_WARM_KEEP_DISK_BYTES = 22 * 1024 * 1024 * 1024

export type BoxTransport = "paired" | "ssh" | "local"
export type BoxRole = "worker" | "monitor" | "master"
export type BoxState = "active" | "draining" | "disabled" | "retired"
export type Pressure = "normal" | "warning" | "critical"
export type TaskMode = "exclusive" | "readonly"
export type TaskStatus = "claimed" | "running" | "done" | "failed" | "cancelled" | "expired"
export type WaitState = "attached" | "detached"

/** One durable wait-queue ticket stored in `_fleet_wait`. */
export interface WaitRow {
  readonly id: string
  readonly seq: number
  readonly claim_key: string | null
  readonly session_id: string | null
  readonly size: BoxSize
  readonly mode: TaskMode
  readonly is_long: number // 0 or 1
  readonly box_key: string | null
  readonly title: string
  readonly kind: string | null
  readonly request_json: string
  readonly enqueued_at_ms: number
  readonly deadline_ms: number
  readonly state: WaitState
  readonly owner_broker: string | null
  readonly detached_at_ms: number | null
  readonly reconnect_until_ms: number | null
  readonly blocked_reason: string | null
  readonly updated_at_ms: number
}

export interface BoxRow {
  readonly id: number
  readonly key: string
  readonly name: string
  readonly is_master: number // 0 or 1
  readonly machine_uid: string | null
  readonly transport: BoxTransport
  readonly address: string | null // e.g. ssh target or paired machine id
  readonly role: BoxRole
  readonly state: BoxState
  readonly os: string | null
  readonly arch: string | null
  readonly cores: number | null
  readonly ram_bytes: number | null
  readonly disk_bytes: number | null
  readonly max_slots: number | null
  readonly load_ceiling: number | null
  readonly tags: readonly string[]
  readonly scan_roots: readonly string[]
  readonly boot_id: string | null
  /** Canonical physical $HOME reported by Tier A (used to expand ~/ scan_roots to real paths). */
  readonly home_dir: string | null
  readonly worker_version: string | null
  readonly connection_type: string | null
  readonly connection_path: string | null
  readonly connection_rtt_ms: number | null
  readonly last_seen_ms: number | null
  readonly last_repo_scan_ms: number | null
  readonly last_error: string | null
  readonly notes: string | null
  /** Nullable: NULL = auto (enabled only for non-master Linux workers); 0 = off; 1 = on. */
  readonly gc_enabled: number | null
  /** 1 when a lease expired on this box and leftover processes have not been cleaned yet (excluded from pick). */
  readonly needs_clean: number
  readonly dirty_reason: string | null
  readonly created_at_ms: number
  readonly updated_at_ms: number
}

export interface RegisterBoxInput {
  readonly key: string
  readonly name?: string
  readonly is_master?: boolean
  readonly machine_uid?: string | null
  readonly transport: BoxTransport
  readonly address?: string | null
  readonly role?: BoxRole
  readonly state?: BoxState
  readonly os?: string | null
  readonly arch?: string | null
  readonly cores?: number | null
  readonly ram_bytes?: number | null
  readonly disk_bytes?: number | null
  readonly max_slots?: number | null
  readonly load_ceiling?: number | null
  readonly tags?: readonly string[]
  readonly scan_roots?: readonly string[]
  readonly notes?: string | null
  readonly gc_enabled?: boolean | null
}

export interface LoadSample {
  readonly box_id: number
  readonly at_ms: number
  readonly load1: number | null
  readonly load5: number | null
  readonly load15: number | null
  readonly cpu_pct: number | null
  readonly mem_used: number | null
  readonly mem_avail: number | null
  readonly mem_total: number | null
  readonly pressure: Pressure | null
  readonly psi_some: number | null
  readonly psi_full: number | null
  readonly disk_free: number | null
  readonly disk_total: number | null
  readonly ext_claims: number
}

export interface LoadRollup {
  readonly box_id: number
  readonly bucket_ms: number
  readonly samples: number
  readonly load1_avg: number | null
  readonly load1_max: number | null
  readonly cpu_avg: number | null
  readonly cpu_max: number | null
  readonly mem_avail_min: number | null
  readonly psi_some_max: number | null
}

export interface CheckoutRow {
  readonly box_id: number
  readonly path: string
  readonly common_git_dir: string | null
  readonly repo_slug: string
  readonly remote_url: string | null
  readonly branch: string | null
  readonly head_sha: string | null
  readonly dirty: number // 0 or 1
  readonly dirty_count: number
  readonly is_worktree: number // 0 or 1
  readonly owner_session: string | null
  readonly last_used_at_ms?: number | null
  readonly checked_at_ms: number
}

export interface TaskRepoRow {
  readonly task_id: string
  readonly repo_slug: string
  readonly checkout_path: string | null
  readonly target_commit: string | null
  readonly target_branch: string | null
  readonly mode: TaskMode
  readonly active_lock: number // 0 or 1
}

export interface TaskRow {
  readonly id: string
  readonly claim_key: string | null
  readonly box_id: number
  readonly box_key: string
  readonly title: string
  readonly kind: string | null
  readonly owner_session: string | null
  readonly owner_agent: string | null
  readonly shell_id: string | null
  readonly mode: TaskMode
  readonly est_ram_bytes: number
  readonly est_cores: number
  readonly status: TaskStatus
  readonly fence: number
  readonly created_at_ms: number
  readonly heartbeat_at_ms: number
  readonly lease_expires_at_ms: number
  /** Inter-command / post-pick grace window in seconds (null on legacy leases -> DEFAULT_GRACE_SEC). */
  readonly grace_sec: number | null
  /** 1 once at least one shell (owner or descendant session) has run under this lease. */
  readonly has_run_shell: number
  /** Exit code of the most recently finished shell under this lease (null if none exited or signal). */
  readonly last_exit_code: number | null
  readonly ended_at_ms: number | null
  readonly error: string | null
  /** Observed output byte count of the bound/tracked shell (used for hung detection). */
  readonly last_output_size: number | null
  readonly last_progress_at_ms: number | null
  /** Non-null when a running shell is still alive but stuck (no output & low CPU >= HUNG_AFTER_MS). Lease is KEPT. */
  readonly hung_since_ms: number | null
  readonly hung_reason: string | null
  readonly repos: readonly TaskRepoRow[]
}

export interface RepoRequirement {
  /** Normalized repo slug (e.g. "anomalyco/opencode") or git URL (normalized automatically). */
  readonly repo: string
  /** Optional target commit SHA (full or prefix >= 7 chars). */
  readonly commit?: string
  /** Optional target branch name (used when commit is absent or misses). */
  readonly branch?: string
  /** Default inherits task mode ("exclusive"). */
  readonly mode?: TaskMode
  /** Positive integer weight (default 1). */
  readonly weight?: number
}

export interface RepoMatchDetail {
  readonly repo: string
  readonly score: 0 | 1 | 2 | 3 | 4
  readonly tier: "exact_clean" | "exact_dirty" | "same_branch" | "warm_or_conflicted" | "missing"
  readonly checkout_path: string | null
  readonly common_git_dir: string | null
  readonly head_sha: string | null
  readonly branch: string | null
  readonly dirty: boolean
  readonly conflicted: boolean
  readonly needs_worktree: boolean
}

/**
 * Hardware-derived worker size. A `large` box has at least 8 cores and 12,000
 * MiB of RAM; everything else (including an unprobed box) is `small`.
 */
export type BoxSize = "small" | "large"
/** A `large` box has at least this many cores. */
export const LARGE_BOX_MIN_CORES = 8
/** A `large` box has at least this much total RAM (tolerating kernel-reserved RAM below nominal 16 GiB). */
export const LARGE_BOX_MIN_RAM_MB = 12_000
/** A request estimating more than this many cores needs a `large` box. */
export const LARGE_REQ_CORES_THRESHOLD = 4
/** A request estimating more than this much RAM needs a `large` box. */
export const LARGE_REQ_RAM_MB_THRESHOLD = 6_000

/** Classify a box from its probed hardware, defaulting unprobed values to `small`. */
export function classifyBoxSize(
  cores: number | null | undefined,
  ramBytes: number | null | undefined,
): BoxSize {
  const c = typeof cores === "number" && Number.isFinite(cores) ? cores : 0
  const ramMb = typeof ramBytes === "number" && Number.isFinite(ramBytes) ? ramBytes / (1024 * 1024) : 0
  return c >= LARGE_BOX_MIN_CORES && ramMb >= LARGE_BOX_MIN_RAM_MB ? "large" : "small"
}

/** The box size a request needs: explicit `size`, else inferred from its core/RAM estimate. */
export function resolveRequestSize(req: Pick<PickRequest, "size" | "est_cores" | "est_ram_mb">): BoxSize {
  if (req.size === "large") return "large"
  if (typeof req.est_cores === "number" && Number.isFinite(req.est_cores) && req.est_cores > LARGE_REQ_CORES_THRESHOLD) {
    return "large"
  }
  if (
    typeof req.est_ram_mb === "number" &&
    Number.isFinite(req.est_ram_mb) &&
    req.est_ram_mb > LARGE_REQ_RAM_MB_THRESHOLD
  ) {
    return "large"
  }
  return "small"
}

export interface PickRequest {
  readonly title?: string
  readonly kind?: string
  readonly repos?: readonly RepoRequirement[]
  readonly mode?: TaskMode
  readonly est_ram_mb?: number
  readonly est_cores?: number
  /** Required box size; defaults to `small` (inferred `large` for est_cores > 4 or est_ram_mb > 6000). */
  readonly size?: BoxSize
  readonly os?: string
  readonly arch?: string
  readonly tags?: readonly string[]
  readonly need_paired?: boolean
  /** Pin to a specific worker box key (still refuses master!). */
  readonly box?: string
  /** Internal hint from broker: true when at least one large request is waiting in the queue. */
  readonly large_waiter_pending?: boolean
  readonly caller_session?: string
  readonly caller_agent?: string
  /** Optional grace window in seconds between commands on a manual pick (default 900s = 15m). */
  readonly grace_sec?: number
  readonly claim_key?: string
  readonly dry_run?: boolean
  readonly now_ms?: number
  /** Expected duration in minutes; at or above `DEFAULT_LONG_DURATION_MIN` the request is long. */
  readonly est_duration_min?: number
  /** Explicit long/short override for reserved-capacity decisions. */
  readonly long?: boolean
  /** Internal/override reserve used by the pure ranker; defaults to 0 inside `rankBoxes`. */
  readonly reserved_free_boxes?: number
  /** Wait in the fair queue instead of failing when no box is free. */
  readonly queue?: boolean
  /** Queue wait in milliseconds (default `DEFAULT_QUEUE_WAIT_MS` when `queue` is set, capped at `MAX_QUEUE_WAIT_MS`). */
  readonly queue_wait_ms?: number
  /** Resume an existing queued wait ticket (e.g. after a broker reload); fails instead of enqueueing fresh if inactive. */
  readonly wait_id?: string
}

/**
 * Whether a request is long work (subject to reserved capacity) or short work
 * (never blocked by the reserve). Readonly work is always short.
 */
export function isLongTaskRequest(
  req: Pick<PickRequest, "kind" | "long" | "est_duration_min" | "mode">,
  longDurationMin?: number,
): boolean {
  if (req.mode === "readonly") return false
  if (req.long === true) return true
  if (req.long === false) return false
  const kind = (req.kind ?? "").trim().toLowerCase()
  if (kind.length > 0 && LONG_TASK_KINDS.has(kind)) return true
  if (
    typeof req.est_duration_min === "number" &&
    req.est_duration_min >= (longDurationMin ?? DEFAULT_LONG_DURATION_MIN)
  ) {
    return true
  }
  return false
}

export interface BoxCandidate {
  readonly box: BoxRow
  readonly latest: LoadSample | null
  readonly checkouts: readonly CheckoutRow[]
  readonly activeTasks: readonly TaskRow[]
}

/** 15-element lexicographic sort key (lower tuple wins). */
export type SortKey = readonly [
  negAdmissible: number,
  /** 1 when a small request sits on a large box it should only fall back to. */
  sizePenalty: number,
  activeExclTasks: number,
  heavyLoadBand: number,
  activeRoTasks: number,
  negC4: number,
  negC3: number,
  negC2: number,
  negC1: number,
  normLoadEff: number,
  cpuPct: number,
  negMemAvailEff: number,
  negDiskFree: number,
  isSsh: number,
  boxId: number,
]

export interface RankedBox {
  readonly box_id: number
  readonly box_key: string
  readonly box_name: string
  readonly transport: BoxTransport
  /** Probed hardware size of this box. */
  readonly size?: BoxSize
  readonly admissible: boolean
  readonly admission_reasons: readonly string[]
  readonly active_excl_tasks: number
  readonly active_ro_tasks: number
  readonly coverage: readonly [c4: number, c3: number, c2: number, c1: number]
  readonly repo_matches: readonly RepoMatchDetail[]
  readonly load_eff_per_core: number
  readonly cpu_pct: number
  readonly mem_avail_eff_bytes: number
  readonly disk_free_bytes: number
  readonly sort_key: SortKey
  readonly summary: string
}

export interface ExcludedBox {
  readonly box_key: string
  readonly reason: string
}

export interface RankResult {
  readonly ranked: readonly RankedBox[]
  readonly excluded: readonly ExcludedBox[]
}

export interface RunRequest extends PickRequest {
  /** Shell command string to execute on the picked worker box. */
  readonly command: string
  /** Working directory on the worker box (defaults to matched repo checkout_path or "~"). */
  readonly workdir?: string
  /** Wait up to this many ms for short commands to finish (default 5000, 0 = immediate background, max 60000). */
  readonly wait_ms?: number
}

export interface RunResult {
  readonly ok: boolean
  readonly box: string | null
  readonly task_id: string | null
  readonly shell_id: string | null
  readonly workdir: string | null
  readonly status: "running" | "done" | "failed" | null
  readonly exited: boolean
  readonly exit_code: number | null
  readonly output_tail: string | null
  readonly lease_released: boolean
  readonly selected: RankedBox | null
  readonly reason: string
  /**
   * True when retrying or waiting in the queue can never satisfy the request:
   * its pinned box is the wrong size, lacks the requested cores/RAM, is the
   * master, does not exist, or has the wrong OS/arch. Such a pick must fail
   * immediately instead of queueing.
   */
  readonly unsatisfiable?: boolean
  /** Time spent in the fair waiting queue before this run got its box. */
  readonly queued_wait_ms?: number
  /** The wait id this run held in the fair queue (resume after reload or withdraw with `boxes.cancel_wait`). */
  readonly wait_id?: string
  /** True when a queued wait ended on broker stop/reload before claiming a box and its ticket is held for retry. */
  readonly retryable?: boolean
  /** Epoch ms until which a detached queue ticket keeps its position for retry. */
  readonly retry_until_ms?: number
}

export interface PickResult {
  readonly ok: boolean
  /**
   * The committed box key: `task.box_key` for a real claim, `selected.box_key` for
   * a dry run, and `null` when the pick failed. Never a stale ranking candidate.
   */
  readonly box?: string | null
  readonly selected: RankedBox | null
  readonly task: TaskRow | null
  readonly existing_claim?: boolean
  readonly reason: string
  readonly ranked: readonly RankedBox[]
  readonly excluded: readonly ExcludedBox[]
  /**
   * True when retrying or waiting in the queue can never satisfy the request:
   * its pinned box is the wrong size, lacks the requested cores/RAM, is the
   * master, does not exist, or has the wrong OS/arch. Such a pick must fail
   * immediately instead of queueing.
   */
  readonly unsatisfiable?: boolean
  /** Time spent in the fair waiting queue before this pick got its box. */
  readonly queued_wait_ms?: number
  /** The wait id this pick held in the fair queue (resume after reload or withdraw with `boxes.cancel_wait`). */
  readonly wait_id?: string
  /** True when a queued wait ended on broker stop/reload before claiming a box and its ticket is held for retry. */
  readonly retryable?: boolean
  /** Epoch ms until which a detached queue ticket keeps its position for retry. */
  readonly retry_until_ms?: number
}

/** One waiter in the broker's fair FIFO queue, shaped for snapshots and `listWaitQueue()`. */
export interface WaitQueueEntry {
  readonly id: string
  readonly position: number
  readonly session_id: string | null
  readonly session_title: string | null
  readonly title: string
  readonly kind: string | null
  /** The box size this waiter needs (`small` or `large`). */
  readonly size: BoxSize
  readonly is_long: boolean
  readonly mode: TaskMode
  readonly enqueued_at_ms: number
  readonly waited_ms: number
  readonly deadline_ms: number
  /** The box this waiter is pinned to (it waits for that box only), or null. */
  readonly box: string | null
  readonly claim_key: string | null
  /** Why the last grant attempt refused this waiter, e.g. its pinned box is busy. */
  readonly blocked_reason: string | null
  /** Whether a live caller is attached, or the ticket is detached awaiting retry after a reload. */
  readonly state?: WaitState
  /** Epoch ms when a detached ticket expires if not resumed; null while attached. */
  readonly reconnect_until_ms?: number | null
}

/** A task's owner, in the flat shape `boxes.list` reports per box. */
export interface TaskOwnerView {
  readonly task_id: string
  readonly title: string
  readonly kind: string | null
  readonly is_long: boolean
  readonly mode: TaskMode
  readonly status: TaskStatus
  readonly owner_session: string | null
  readonly owner_session_title: string | null
  readonly idle_sec: number
  /** When the claim was created. */
  readonly created_at_ms?: number
  /** Age of the claim in whole seconds at snapshot time. */
  readonly claimed_sec?: number
  /** Single-shell `boxes.run` (`shell_id != null`) or manual `boxes.pick` (`shell_id == null`). */
  readonly lease_kind?: "run" | "pick"
  /** True once at least one shell has started under this lease. */
  readonly has_run_shell?: boolean
  /** Whole seconds left in a manual `pick`'s grace window with no tracked running shell, else null. */
  readonly grace_remaining_sec?: number | null
  readonly hung: boolean
  readonly hung_reason: string | null
}

/** Terminal outcome of a request that entered the fair waiting queue. */
export type QueueWaitOutcome = "granted" | "timeout" | "cancelled" | "stopped"

/** Queue wait summary for one box size or the whole fleet over a lookback window. */
export interface QueueWaitStats {
  /** Settled queued waits in the window (excludes immediate picks that never queued). */
  readonly count: number
  readonly granted: number
  readonly timed_out: number
  readonly cancelled: number
  readonly stopped: number
  /** Settled waits pinned to a specific `box` (distinguishes pin contention from fleet shortage). */
  readonly pinned: number
  /** Wait-time distribution across settled waits in ms (null when `count === 0`). */
  readonly total_ms: number
  readonly avg_ms: number | null
  readonly p50_ms: number | null
  readonly p95_ms: number | null
  readonly max_ms: number | null
  /** Wait time across unpinned settled waits only in ms (null when none). */
  readonly unpinned_avg_ms: number | null
  readonly unpinned_max_ms: number | null
  /** Waiters currently sitting in `wait_queue` at snapshot time. */
  readonly current_count: number
  readonly current_max_ms: number | null
}

/** Claim duration and trailing idle-time summary for one box size or the whole fleet. */
export interface ClaimStats {
  /** Finished leases whose `ended_at_ms` falls within the lookback window. */
  readonly ended: number
  /** Finished single-shell `boxes.run` leases (`shell_id != null`). */
  readonly run_count: number
  /** Finished manual `boxes.pick` leases (`shell_id == null`). */
  readonly pick_count: number
  /** Finished `exclusive` leases (each holds a whole worker). */
  readonly exclusive_count: number
  /** Finished leases that ended with status `expired`. */
  readonly expired_count: number
  /** Finished manual `pick` leases whose trailing idle reached their grace window. */
  readonly grace_ended_count: number
  /** Finished manual `pick` leases that never started a shell (`has_run_shell = 0`). */
  readonly unused_pick_count: number
  /** Full claim duration (whole seconds) across finished leases in the window. */
  readonly claimed_sec_total: number
  readonly claimed_sec_avg: number | null
  readonly claimed_sec_p50: number | null
  readonly claimed_sec_p95: number | null
  readonly claimed_sec_max: number | null
  /**
   * Trailing idle time (whole seconds) from last recorded activity to lease end
   * on finished manual `pick` leases (excludes earlier inter-command gaps;
   * `boxes.run` leases have 0 grace and are excluded).
   */
  readonly idle_tail_sec_total: number
  readonly pick_idle_tail_sec_avg: number | null
  readonly idle_tail_sec_max: number | null
  /**
   * Exclusive lease time and manual-pick trailing idle time (whole seconds)
   * clipped to `[now - window_ms, now]`, including currently active exclusive
   * leases. Compare against `workers * (window_ms / 1000)` for utilization.
   */
  readonly exclusive_claimed_sec_in_window: number
  readonly exclusive_idle_tail_sec_in_window: number
  /** Currently active leases at snapshot time. */
  readonly active_count: number
  readonly active_pick_count: number
  readonly active_claimed_sec_total: number
  /** Idle time (whole seconds) across active manual `pick` leases with no tracked running shell. */
  readonly active_idle_sec_total: number
  readonly active_idle_sec_max: number | null
}

/** Per-size capacity and recent queue/claim visibility for fleet sizing. */
export interface SizeSizingStats {
  /** Active, non-master `role = "worker"` boxes of this size (online, stale, or offline). */
  readonly workers: number
  /** Subset of `workers` whose last probe is within `STALE_AFTER_MS`. */
  readonly online_workers: number
  /** Subset of `online_workers` that are clean and hold no active exclusive lease. */
  readonly free_workers: number
  readonly queue: QueueWaitStats
  readonly claims: ClaimStats
}

/** Lightweight queue wait and claim/idle visibility for sizing the worker fleet. */
export interface FleetSizingStats {
  /** Lookback window length in ms (default `DEFAULT_STATS_WINDOW_MS`, capped at `TASK_RETENTION_MS`). */
  readonly window_ms: number
  readonly queue: QueueWaitStats
  readonly claims: ClaimStats
  readonly by_size: {
    readonly small: SizeSizingStats
    readonly large: SizeSizingStats
  }
}

export interface SnapshotBox {
  readonly id: number
  readonly key: string
  readonly name: string
  readonly is_master: boolean
  readonly transport: BoxTransport
  readonly role: BoxRole
  readonly state: BoxState
  readonly status: "online" | "offline" | "stale" | "draining" | "disabled" | "retired"
  readonly os: string | null
  readonly arch: string | null
  readonly cores: number | null
  readonly ram_bytes: number | null
  /** Probed hardware size: `large` needs >= 8 cores and >= 12,000 MiB RAM. */
  readonly size?: BoxSize
  readonly max_slots: number
  readonly tags: readonly string[]
  readonly worker_version: string | null
  readonly connection:
    | {
        readonly type: string
        readonly path?: string | null
        readonly rtt_ms?: number | null
      }
    | BoxTransport
    | null
  /** Flat owner view: latest load1 (or null when no probe has landed). */
  readonly load?: number | null
  /** Flat owner view: latest available RAM in MiB (or null). */
  readonly free_ram_mb?: number | null
  /** Flat owner view: every active task on the box with its owner and idleness. */
  readonly claims?: readonly TaskOwnerView[]
  readonly last_seen_ms: number | null
  readonly last_repo_scan_ms: number | null
  readonly last_error: string | null
  readonly needs_clean: boolean
  readonly dirty_reason: string | null
  readonly latest: LoadSample | null
  readonly history: readonly LoadSample[]
  readonly active_tasks: readonly TaskRow[]
  readonly checkouts: readonly CheckoutRow[]
}

export interface FleetSnapshot {
  readonly generated_at_ms: number
  readonly server_hostname: string
  readonly db_path: string
  /** True only while the periodic poller is actually live (started, not stopped, timers armed). */
  readonly polling: boolean
  readonly last_poll_at_ms: number | null
  /** Age of the last completed poll, or null when no poll has completed yet. */
  readonly poll_age_ms?: number | null
  /** True when polling is enabled but no poll is landing (stopped timer or a stall past POLL_STALL_AFTER_MS). */
  readonly poll_stalled?: boolean
  /** Why the poller is stalled, when it is. */
  readonly poll_stall_reason?: string | null
  readonly interval_ms: number
  readonly boxes: readonly SnapshotBox[]
  /** Waiters currently queued for a box, in fair order. */
  readonly wait_queue?: readonly WaitQueueEntry[]
  /** Free workers held back for short work. */
  readonly reserved_free_boxes?: number
  /** Workers that would count as free capacity right now. */
  readonly free_workers?: number
  /** Free workers split by box size, for per-size reserved capacity. */
  readonly free_workers_by_size?: { readonly small: number; readonly large: number }
  /** Lightweight queue wait and claim/idle time summary for fleet sizing. */
  readonly stats?: FleetSizingStats
}

export interface PluginOptions {
  /** Override SQLite file path (default ~/.local/share/opencode-machines/fleet.db). */
  readonly dbPath?: string
  /** Optional JSON file listing manually registered boxes to import on boot. */
  readonly boxesFile?: string
  /** Default directories scanned by Tier B repo probe (default ["~/projects"]). */
  readonly scanRoots?: readonly string[]
  /** Override local OpenCode server base URL (auto-discovered if omitted). */
  readonly serverUrl?: string
  /** Disable background polling loops (useful in tests). */
  readonly poll?: boolean
  /** Free workers kept for short work (default `DEFAULT_RESERVED_FREE_BOXES`, env `OPENCODE_BOXES_RESERVED_FREE`). */
  readonly reservedFreeBoxes?: number
  /** How long a detached queue ticket keeps its position after a broker stop/reload (default 30000 ms, max 300000 ms). */
  readonly queueReconnectGraceMs?: number
}

export interface CleanRequest {
  readonly box?: string
  readonly repo?: string
  readonly older_than_hours?: number
  readonly force?: boolean
  readonly dry_run?: boolean
  readonly low_disk?: boolean
}

export type CleanSkipReason =
  | "active_lock"
  | "active_task_id"
  | "active_process"
  | "within_grace"
  | "dirty"
  | "unpushed"
  | "warm_keep"
  | "outside_managed_root"
  | "repo_filter"

export interface CleanCandidate {
  readonly path: string
  readonly repo_slug: string | null
  readonly task_id: string | null
  readonly action: "remove" | "removed" | "skip"
  readonly reason?: CleanSkipReason
  readonly age_ms: number
  readonly dirty: boolean
  readonly unpushed: boolean
}

export interface CleanBoxResult {
  readonly box_key: string
  readonly skipped_box?: string
  readonly dry_run: boolean
  readonly removed: number
  readonly caches_evicted: boolean
  readonly bytes_reclaimed: number | null
  readonly disk_free_before: number | null
  readonly disk_free_after: number | null
  readonly items: readonly CleanCandidate[]
  readonly error?: string
}

export interface CleanResult {
  readonly dry_run: boolean
  readonly total_removed: number
  readonly total_bytes_reclaimed: number
  readonly boxes: readonly CleanBoxResult[]
}

/** Whether automatic worktree GC is enabled for a box (NULL = auto: Linux workers only, never macOS or master). */
export function isGcEnabled(box: Pick<BoxRow, "is_master" | "role" | "os" | "gc_enabled">): boolean {
  if (box.is_master === 1 || box.role !== "worker") return false
  if (box.gc_enabled !== null && box.gc_enabled !== undefined) return box.gc_enabled === 1
  return (box.os ?? "").toLowerCase() === "linux"
}

/**
 * Deterministic managed worktree path: `<root>/zz_worktrees/<owner__repo>--<taskId>`.
 * Slashes in `repoSlug` become `__` so the directory stays at depth 2 inside `root`.
 */
export function managedWorktreePath(scanRoot: string, repoSlug: string, taskId: string): string {
  const root = scanRoot.replace(/\/+$/, "") || "~/projects"
  const safeRepo = normalizeRepoSlug(repoSlug).replace(/[^a-z0-9._-]+/g, "__").replace(/^_+|_+$/g, "") || "repo"
  const safeTask = taskId.replace(/[^a-zA-Z0-9._-]+/g, "") || "task"
  return root + "/" + WORKTREE_DIR_NAME + "/" + safeRepo + "--" + safeTask
}

/** Extract `tsk_<hex>` suffix from a managed worktree path, if present. */
export function taskIdFromWorktreePath(wtPath: string): string | null {
  const base = wtPath.replace(/\/+$/, "").split("/").pop() ?? ""
  const match = base.match(/--(tsk_[a-f0-9]+)$/i)
  return match ? match[1] : null
}

/** True iff a box represents the master/control-plane host (never selectable for tasks). */
export function isMasterBox(
  box: Pick<BoxRow, "is_master" | "transport" | "role" | "key">,
): boolean {
  return box.is_master === 1 || box.transport === "local" || box.role === "master" || box.key === "local"
}

/** Case-insensitive exact SHA match, or prefix match when the shorter string is >= 7 chars. */
export function commitMatches(actual: string | null | undefined, target: string | null | undefined): boolean {
  if (!actual || !target) return false
  const a = actual.trim().toLowerCase()
  const b = target.trim().toLowerCase()
  if (!a || !b) return false
  if (a === b) return true
  const minLen = Math.min(a.length, b.length)
  return minLen >= 7 && (a.startsWith(b) || b.startsWith(a))
}

/** Expand a leading `~` or `~/` using the box's canonical `home_dir`, if known. */
export function expandHomePath(raw: string, homeDir: string | null | undefined): string {
  if (!homeDir) return raw
  const home = homeDir.replace(/\/+$/, "")
  if (raw === "~") return home
  if (raw.startsWith("~/")) return home + raw.slice(1)
  return raw
}

/** Default slot count matching Headroom: clamp(floor(cores / 6), 1, 4). */
export function defaultSlots(cores: number | null | undefined): number {
  if (!cores || cores <= 0) return 1
  return Math.max(1, Math.min(4, Math.floor(cores / 6)))
}

/** Default load ceiling matching Headroom: cores (or 1 until known). */
export function defaultLoadCeiling(cores: number | null | undefined): number {
  if (!cores || cores <= 0) return 1
  return cores
}

/** Normalize a git remote URL or slug to canonical lowercase "owner/repo" (or basename). */
export function normalizeRepoSlug(raw: string): string {
  const s = raw.trim().replace(/\/+$/, "").replace(/\.git$/i, "")
  if (!s) return ""
  // SSH SCP-like: git@github.com:owner/repo
  const scp = s.match(/^[^@/\s]+@[^:/\s]+:(.+)$/)
  if (scp) return scp[1].replace(/^\/+/, "").toLowerCase()
  // URL: https://github.com/owner/repo or ssh://git@github.com/owner/repo
  const url = s.match(/^[a-z][a-z0-9+.-]*:\/\/[^/]+\/(.+)$/i)
  if (url) return url[1].replace(/^\/+/, "").toLowerCase()
  return s.toLowerCase()
}
