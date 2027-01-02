/**
 * FleetBroker — the stateful poller that ties FleetDb, the box transport and
 * the placement ranker together.
 *
 * One broker per OpenCode server process owns:
 *   • the master ("local") box and any paired/SSH boxes,
 *   • the 15s Tier A load probe and 3m Tier B checkout scan,
 *   • task leases (claim, heartbeat, release, reaping, shell events),
 *   • a process-global singleton shared by every OpenCode project Location.
 *
 * Every database mutation that a caller can observe goes through here, so the
 * RPC layer only has to subscribe to onChange() to know when to re-broadcast.
 */

import { createHash, randomBytes } from "node:crypto"
import { existsSync, readFileSync, realpathSync } from "node:fs"
import { homedir, hostname } from "node:os"
import path from "node:path"
import { fileURLToPath, pathToFileURL } from "node:url"

import { DEFAULT_PRUNE_BATCH_SIZE, FleetDb } from "./db.ts"
import {
  buildWorktreeListScript,
  buildWorktreeRemoveScript,
  parseWorktreeList,
  parseWorktreeRemoveOutput,
  planBoxClean,
} from "./gc.ts"
import {
  buildCgroupAliveScript,
  buildCgroupCleanupScript,
  buildIdleBoxSweepScript,
  wrapCommandInTaskScope,
} from "./cgroup.ts"
import { buildTierBScript, cpuPercent, parseTierA, parseTierB, TIER_A_SCRIPT } from "./probes.ts"
import type { TickBaseline, TierAResult } from "./probes.ts"
import { countFreeWorkersBySize, pinnedUnsatisfiableReason, rankBoxes } from "./rank.ts"
import { buildLegacyWorkerBusyScript, createDefaultTransport } from "./transport.ts"
import type { BoxTransportRunner, ShellStatusInfo } from "./transport.ts"
import {
  DEFAULT_QUEUE_RECONNECT_GRACE_MS,
  MAX_QUEUE_RECONNECT_GRACE_MS,
  classifyBoxSize,
  expandHomePath,
  isGcEnabled,
  isLongTaskRequest,
  isMasterBox,
  managedWorktreePath,
  normalizeRepoSlug,
  resolveRequestSize,
} from "./types.ts"
import type {
  BoxCandidate,
  BoxRow,
  BoxSize,
  BoxState,
  BoxTransport,
  CheckoutRow,
  CleanBoxResult,
  CleanRequest,
  CleanResult,
  ExcludedBox,
  FleetSnapshot,
  PickRequest,
  PickResult,
  PluginOptions,
  QueueWaitOutcome,
  RankedBox,
  RegisterBoxInput,
  RunRequest,
  RunResult,
  TaskMode,
  TaskOwnerView,
  TaskRow,
  WaitQueueEntry,
  WaitRow,
  WaitState,
} from "./types.ts"

/*
 * Constants mirrored from ./types.ts. They are repeated locally so this module
 * does not execute that contracts file at runtime (the rest of the server has
 * the same rule); keep them in sync if the shared values change.
 */
const TIER_A_INTERVAL_MS = 15_000
const TIER_B_INTERVAL_MS = 180_000
const PRUNE_INTERVAL_MS = 3_600_000
const REAPER_INTERVAL_MS = 5_000
const STALE_AFTER_MS = 45_000
/** A periodic poller with no completed Tier A pass for this long is reported stalled. */
const POLL_STALL_AFTER_MS = 45_000
/** What `boxes.list` says when a Tier A probe had to be evicted. */
const STALLED_PROBE_ERROR = "Tier A probe stalled (>45s); evicted"
/** Inter-command grace kept after a manual pick or its last shell exits (15 minutes). */
const DEFAULT_GRACE_SEC = 900
/**
 * A "running" shell whose box reports ALIVE=0 on an online Linux box is a
 * phantom (the remote process died, the API record did not) after this long.
 */
const PHANTOM_SHELL_GRACE_MS = 60_000
const HUNG_AFTER_MS = 15 * 60 * 1000
const HUNG_MAX_CPU_PCT = 5
const HUNG_MAX_LOAD_PER_CORE = 0.08
const DEFAULT_RUN_WAIT_MS = 5_000
const MAX_RUN_WAIT_MS = 60_000
const RUN_OUTPUT_TAIL_BYTES = 16 * 1024
const RUN_POLL_MS = 100
const GC_INTERVAL_MS = 60 * 60 * 1000
const GC_PRESSURE_COOLDOWN_MS = 10 * 60 * 1000
const GC_LOW_DISK_BYTES = 10 * 1024 * 1024 * 1024
const GC_CACHE_EVICT_BYTES = 8 * 1024 * 1024 * 1024
/** `_fleet_meta` keys tracking last successful hourly maintenance and active leases. */
const LAST_PRUNE_META_KEY = "last_prune_at_ms"
const LAST_GC_META_KEY = "last_gc_at_ms"
const PRUNE_LEASE_META_KEY = "prune_lease"
const GC_LEASE_META_KEY = "gc_lease"
/** Short delay before overdue startup catch-up so boot stays non-blocking and sub-second churn is quiet. */
const PRUNE_STARTUP_DELAY_MS = 2_000
const GC_STARTUP_DELAY_MS = 5_000
/** Upper bound auto GC waits for the initial startup refresh before inspecting current DB state. */
const GC_STARTUP_REFRESH_WAIT_MS = 30_000
/** Macrotask pause between bounded prune batches so RPC/I/O stays responsive on huge backlogs. */
const PRUNE_BATCH_YIELD_MS = 10
/** Maximum batches per single prune pass before releasing the lease and pausing briefly. */
const PRUNE_MAX_BATCHES_PER_PASS = 25
/** Pause between bounded prune passes while a backlog still has expired rows remaining. */
const PRUNE_CONTINUE_DELAY_MS = 1_000
/** Lease TTLs preventing concurrent maintenance across broker generations or processes. */
const PRUNE_LEASE_TTL_MS = 60_000
const GC_LEASE_TTL_MS = 5 * 60_000
/** Retry delay after a failed maintenance pass or when all GC-eligible boxes are offline. */
const MAINTENANCE_RETRY_DELAY_MS = 5 * 60_000
/** Free workers kept for short work when no option or env overrides it. */
const DEFAULT_RESERVED_FREE_BOXES = 1
/** Default fair-queue wait when `queue: true` carries no explicit wait (5 minutes). */
const DEFAULT_QUEUE_WAIT_MS = 300_000
/** Hard cap on any queued wait (30 minutes). */
const MAX_QUEUE_WAIT_MS = 1_800_000
/** Maximum consecutive in-process re-attaches by a live shared-broker proxy across reloads. */
const MAX_PROXY_REATTACHES = 8
/** Largest safe 32-bit signed delay for `setTimeout`. */
const MAX_TIMER_DELAY_MS = 2_147_483_647
const DETACHED_BLOCKED_REASON = "awaiting caller retry after broker reload"
/** Bound on cached session titles, so a long-lived broker cannot grow without limit. */
const SESSION_TITLE_CACHE_MAX = 500
/** How long `snapshotWithTitles()` waits for fresh titles before answering anyway. */
const SNAPSHOT_TITLE_TIMEOUT_MS = 1_500
/** Bounds on in-memory remote tool activity tracking so a lost end event cannot leak memory. */
const MAX_IN_FLIGHT_TOOL_CALLS = 1_000
const MAX_ACTIVE_EXECUTES = 1_000
const MAX_RECENT_TOOL_CALLS = 1_000
const MAX_RECENT_ENDED_JOBS = 500

/** Default SQLite location, shared with the rest of the plugin. */
const DEFAULT_DB_PATH = path.join(homedir(), ".local/share/opencode-machines/fleet.db")
/** Optional hand-maintained box list imported on boot. */
const DEFAULT_BOXES_FILE = path.join(homedir(), ".config/opencode/boxes.json")
/** Key of the process-global broker registry. */
const SHARED_REGISTRY_KEY = "__opencodeMachinesBrokers"
/** Key of the process-global cross-generation holder map (see `getSharedBroker`). */
const SHARED_HOLDERS_KEY = "__opencodeMachinesHolders"
/** Key of the process-global cross-generation `onChange` listener map (see `getSharedBroker`). */
const SHARED_LISTENERS_KEY = "__opencodeMachinesListeners"
/** Key of the process-global monotonic module-evaluation counter (prevents stale downgrades). */
const SHARED_SEQ_KEY = "__opencodeMachinesBrokerSeq"

/** One `shell.*` event from the host: created, exited or deleted. */
export interface ShellEventInfo {
  readonly id?: string
  readonly cwd?: string
  readonly file?: string
  readonly sessionID?: string
  readonly exitCode?: number | null
  readonly status?: string
}

/** A shell the broker saw start on a box, tracked until it exits or the reaper loses it. */
interface RunningShell {
  readonly id: string
  readonly boxKey: string
  readonly sessionId: string | null
  readonly taskId: string
  readonly startedAtMs: number
  /** True when the shell predates the lease and was adopted from `unattachedShells`. */
  readonly adopted?: boolean
}

/** The last known exit of a shell id, kept briefly so a shell that exits while its lineage resolves is still recorded. */
interface RecentExit {
  readonly exitCode: number | null
  readonly atMs: number
}

/** A remote file/transfer tool call starting against one or more worker boxes. */
export interface ToolActivityInfo {
  readonly callId?: string
  readonly sessionId?: string
  readonly messageId?: string
  readonly boxKeys: readonly string[]
  /** True when the call runs nested inside an outer Code Mode `execute` call. */
  readonly nested?: boolean
}

/** A remote file/transfer tool call finishing (completed, failed, or redirected). */
export interface ToolActivityEndInfo {
  readonly callId?: string
  readonly sessionId?: string
  readonly boxKeys?: readonly string[]
  /** Defaults to true; pass false when a call was renamed away from remote file tools. */
  readonly refresh?: boolean
}

/** An in-flight remote file/transfer tool call holding matching manual leases. */
interface ActiveToolCall {
  readonly callId: string
  readonly sessionId: string
  readonly messageId: string | null
  readonly nested: boolean
  readonly boxKeys: Set<string>
  readonly taskIds: Set<string>
  /** Tasks released/expired while this call's lineage lookup was still running. */
  readonly releasedTaskIds: Set<string>
  readonly startedAtMs: number
  /** Background Code Mode job id when a top-level call moved to the background. */
  jobId: string | null
  resolving: boolean
  pending: Promise<void> | null
  ended: boolean
  endedAtMs: number | null
  refreshOnEnd: boolean
}

/** An outer Code Mode `execute` call, used to scope nested calls and background jobs. */
interface ActiveExecuteCall {
  readonly callId: string
  readonly sessionId: string
  readonly messageId: string
  jobId: string | null
}

/** One queued `pickOrWait` caller, held until a fair drain can grant it a box. */
interface WaitQueueWaiter {
  readonly id: string
  readonly seq: number
  request: PickRequest
  /** Box size this waiter needs, resolved once at enqueue time. */
  readonly size: BoxSize
  readonly sessionId: string | null
  readonly enqueuedAtMs: number
  readonly deadlineMs: number
  readonly signal?: AbortSignal
  timer: ReturnType<typeof setTimeout> | null
  settled: boolean
  resolve: (result: PickResult) => void
  /** Why the last drain could not grant this waiter (shown in `boxes.list`). */
  lastReason: string | null
  /** Detaches the caller's abort listener once the waiter settles. */
  detach: (() => void) | null
}

interface FairKey {
  readonly size: BoxSize
  readonly lastGrant: number
  readonly seq: number
}

type WaitTicketResolution =
  | { readonly kind: "none" }
  | { readonly kind: "resume"; readonly row: WaitRow }
  | { readonly kind: "replace_claim_key"; readonly row: WaitRow }
  | { readonly kind: "reject"; readonly result: PickResult }

/** The public broker contract used by server.ts, tools and tests. */
export interface FleetBroker {
  readonly db: FleetDb
  readonly transport: BoxTransportRunner
  readonly dbPath: string
  /** True when this broker was created with the poller enabled (`poll !== false`). */
  readonly pollEnabled?: boolean
  /** True while the poll timers are armed on a started, non-stopped broker. */
  isPolling?(): boolean
  start(): void
  stop(): void
  changeCounts(): ReturnType<FleetDb['changeCounts']>
  onChange(listener: () => void): () => void
  refresh(opts?: { boxKey?: string; repos?: boolean; targetPath?: string }): Promise<{ probed: number; errors: number }>
  refreshRepos(boxKey: string, targetPath?: string): Promise<number>
  clean(request?: CleanRequest): Promise<CleanResult>
  pick(request: PickRequest): PickResult
  /** Pick now, or wait in the fair FIFO queue until a box frees up or the wait expires. */
  pickOrWait(
    request: PickRequest,
    opts?: { signal?: AbortSignal; onEnqueue?: (waitId: string) => void },
  ): Promise<PickResult>
  /** Waiters in fair order, shaped for `boxes.list` and operators. */
  listWaitQueue(): readonly WaitQueueEntry[]
  /**
   * Withdraw queued picks: by wait id, by the pick's claim_key, or every
   * waiter a session owns. Each withdrawn caller gets `ok: false` at once.
   */
  cancelWait(selector: { id?: string; claim_key?: string; session_id?: string }, reason?: string): readonly WaitQueueEntry[]
  /** A session ended (deleted, interrupted or failed): withdraw its waiters and settle non-surviving tool calls. */
  handleSessionEvent?(type: "deleted" | "interrupted" | "failed", sessionId: string): number
  /** Try to grant queued waiters against current capacity. */
  drainWaitQueue(): void
  /** Pick a worker, start the command in a shell and (optionally) wait for it to exit. */
  run(request: RunRequest, opts?: { signal?: AbortSignal }): Promise<RunResult>
  /** Check tracked shells and idle manual claims for liveness, cleaning up dead work. */
  reapTasks(): Promise<{ released: number; expired: number; hung: number; cleaned: number; phantom: number }>
  register(input: RegisterBoxInput): BoxRow
  remove(key: string): boolean
  setState(key: string, state: BoxState): BoxRow | null
  release(taskId: string, opts?: { status?: "done" | "failed" | "cancelled"; error?: string | null }): TaskRow | null
  /**
   * Await the cleanup a finished lease started, or start one when the box is
   * still flagged. Every release path uses it so explicit `boxes.release`
   * returns only once the box is clean and ready to pick again (Rule 6).
   */
  cleanupTask?(boxKey: string, taskId: string): Promise<boolean>
  /**
   * Wrap a plain `tools.shell` command in the active manual claim's task scope
   * (systemd slice, Docker proxy and `OPENCODE_TASK_ID`), when the session (or
   * an ancestor) owns a lease on that box. Returns the command unchanged when
   * no claim matches or the box cannot scope it.
   */
  wrapShellCommandForSession?(boxKey: string, sessionId: string | undefined, command: string): Promise<string>
  /**
   * Record the start of a remote file/transfer tool call (`edit`, `write`,
   * `patch`, `machine.copy`). Refreshes matching live manual leases owned by
   * `sessionId` (or an ancestor) and holds them across reaper passes until the
   * call settles. Without `callId`, refreshes once without holding.
   */
  beginToolActivity?(info: ToolActivityInfo): Promise<readonly string[]>
  /**
   * Settle an in-flight remote tool call on completion, error, or redirect and
   * refresh the still-live manual leases it bound to. When `callId` was never
   * seen (e.g. after a plugin reload), refreshes matching live manual leases
   * for `boxKeys` and `sessionId` if `refresh` is not false.
   */
  endToolActivity?(info: ToolActivityEndInfo): Promise<readonly string[]>
  /**
   * Track an outer Code Mode `execute` call so nested remote tool calls that
   * never receive `execute.after` (interrupt, permission decline defect, or a
   * later `execute.before` rejection) clear when the script settles, and
   * backgrounded scripts survive foreground turn interruptions.
   */
  beginExecuteCall?(info: { callId: string; sessionId: string; messageId: string }): void
  /**
   * Settle a top-level tool call or `execute` script from `session.tool.success`
   * / `session.tool.failed` (or `execute.after` for `execute`). A `success`
   * with `jobId` means the call moved to the background and remains in flight.
   */
  handleToolEvent?(type: "success" | "failed", info: { callId: string; jobId?: string }): void
  /** Settle a backgrounded Code Mode job once `experimental.job.updated` leaves `running`. */
  handleJobEvent?(info: { jobId: string; status: "running" | "completed" | "error" | "cancelled" }): void
  handleShellEvent(type: "created" | "exited" | "deleted", info: ShellEventInfo): void
  /** One owner view of the fleet: boxes with flat status/claim fields, wait queue and sizing stats. */
  snapshot(historyLimit?: number, statsWindowMs?: number): FleetSnapshot
  /** `snapshot()` after resolving any missing session titles (never fails; bounded wait). */
  snapshotWithTitles(historyLimit?: number, statsWindowMs?: number): Promise<FleetSnapshot>
  getSnapshot(historyLimit?: number, statsWindowMs?: number): FleetSnapshot
  importBoxesFile(filePath: string): number
}

function errorMessage(error: unknown): string {
  if (error instanceof Error && error.message.trim().length > 0) return error.message.trim()
  const text = String(error).trim()
  return text.length > 0 ? text : "probe failed"
}

/**
 * Human-readable explanation when no worker survived the ranker's hard gates.
 * A pinned request names its box first so the reason it was not ready is not
 * buried behind every other excluded box.
 */
function buildNoBoxReason(excluded: readonly ExcludedBox[], pinned?: string): string {
  if (excluded.length === 0) return "no worker boxes are registered"
  const ordered = pinned
    ? [
        ...excluded.filter((entry) => entry.box_key === pinned),
        ...excluded.filter((entry) => entry.box_key !== pinned),
      ]
    : excluded
  return (
    "no eligible worker box: " +
    ordered.map((entry) => entry.box_key + " (" + entry.reason + ")").join(", ")
  )
}

/** Extract the machine prefix from a shell cwd such as `mac:/Users/me`. */
function parseBoxKey(cwd: string | undefined): string | undefined {
  if (typeof cwd !== "string") return undefined
  const match = cwd.match(/^([^/:\\]+):/)
  if (!match) return undefined
  const key = match[1].trim()
  if (!key) return undefined
  // A single letter is a Windows drive, not a paired machine id.
  if (/^[A-Za-z]$/.test(key)) return undefined
  return key
}

/**
 * Best-effort home directory for a box whose Tier A probe has not reported one
 * yet: the prefix before /projects/ on an existing checkout or common git dir.
 */
function deriveHomeDir(
  matches: ReadonlyArray<{ checkout_path: string | null; common_git_dir: string | null }>,
): string | null {
  for (const match of matches) {
    for (const candidate of [match.checkout_path, match.common_git_dir]) {
      if (!candidate) continue
      const at = candidate.indexOf("/projects/")
      if (at > 0) return candidate.slice(0, at)
    }
  }
  return null
}

/** Resolve the shared-registry key: absolute paths, memory and URI databases kept verbatim. */
function resolveDbPath(dbPath: string | undefined): string {
  const raw = dbPath?.trim() || DEFAULT_DB_PATH
  if (raw === ":memory:" || raw.startsWith("file:")) return raw
  return path.resolve(raw)
}

/* -------------------------------------------------------------------------- */
/* boxes.json import                                                          */
/* -------------------------------------------------------------------------- */

interface BoxFileEntry {
  readonly key?: unknown
  readonly name?: unknown
  readonly address?: unknown
  readonly host?: unknown
  readonly transport?: unknown
  readonly role?: unknown
  readonly state?: unknown
  readonly os?: unknown
  readonly arch?: unknown
  readonly tags?: unknown
  readonly scan_roots?: unknown
  readonly notes?: unknown
  readonly max_slots?: unknown
  readonly load_ceiling?: unknown
}

function stringField(value: unknown): string | undefined {
  return typeof value === "string" && value.trim().length > 0 ? value.trim() : undefined
}

function stringList(value: unknown): string[] | undefined {
  if (!Array.isArray(value)) return undefined
  const list = value.filter((item): item is string => typeof item === "string" && item.trim().length > 0)
  return list.length > 0 ? list : undefined
}

function numberField(value: unknown): number | undefined {
  return typeof value === "number" && Number.isFinite(value) ? value : undefined
}

function toTransport(value: unknown): BoxTransport {
  return value === "paired" || value === "local" || value === "ssh" ? value : "ssh"
}

function toBoxState(value: unknown): BoxState | undefined {
  return value === "active" || value === "draining" || value === "disabled" || value === "retired"
    ? value
    : undefined
}

function parseBoxesFile(filePath: string): RegisterBoxInput[] {
  let parsed: unknown
  try {
    parsed = JSON.parse(readFileSync(filePath, "utf8"))
  } catch {
    return []
  }

  const rawList: unknown = Array.isArray(parsed)
    ? parsed
    : parsed && typeof parsed === "object" && Array.isArray((parsed as { boxes?: unknown }).boxes)
      ? (parsed as { boxes: unknown[] }).boxes
      : []

  const inputs: RegisterBoxInput[] = []
  for (const item of rawList) {
    if (!item || typeof item !== "object") continue
    const raw = item as BoxFileEntry
    const address = stringField(raw.address) ?? stringField(raw.host) ?? null
    const key = stringField(raw.key) ?? stringField(raw.name) ?? address
    if (!key) continue

    const transport = toTransport(raw.transport)
    const role =
      raw.role === "worker" || raw.role === "monitor" || raw.role === "master" ? raw.role : undefined
    inputs.push({
      key,
      name: stringField(raw.name) ?? key,
      transport,
      address: transport === "local" ? null : address,
      role,
      state: toBoxState(raw.state),
      os: stringField(raw.os),
      arch: stringField(raw.arch),
      tags: stringList(raw.tags),
      scan_roots: stringList(raw.scan_roots),
      notes: stringField(raw.notes),
      max_slots: numberField(raw.max_slots),
      load_ceiling: numberField(raw.load_ceiling),
    })
  }
  return inputs
}

/* -------------------------------------------------------------------------- */
/* Broker                                                                     */
/* -------------------------------------------------------------------------- */

/** Resolve how many free workers to keep for short work: option, then env, then default. */
function resolveReservedFreeBoxes(value: number | undefined): number {
  if (typeof value === "number" && Number.isFinite(value)) return Math.max(0, Math.floor(value))
  const raw = process.env.OPENCODE_BOXES_RESERVED_FREE
  if (raw !== undefined && raw.trim().length > 0) {
    const parsed = Number.parseInt(raw.trim(), 10)
    if (Number.isFinite(parsed)) return Math.max(0, parsed)
  }
  return DEFAULT_RESERVED_FREE_BOXES
}

function resolveQueueReconnectGraceMs(value: number | undefined): number {
  if (typeof value === "number" && Number.isFinite(value)) {
    return Math.min(MAX_QUEUE_RECONNECT_GRACE_MS, Math.max(0, Math.floor(value)))
  }
  return DEFAULT_QUEUE_RECONNECT_GRACE_MS
}

function normalizeOptionalKey(value: string | undefined | null): string | null {
  return typeof value === "string" && value.length > 0 ? value : null
}

function normalizeConstraintText(value: string | undefined | null): string | null {
  if (typeof value !== "string") return null
  const trimmed = value.trim().toLowerCase()
  return trimmed.length > 0 ? trimmed : null
}

function normalizeTags(tags: readonly string[] | undefined): string[] {
  if (!Array.isArray(tags) || tags.length === 0) return []
  return [...new Set(tags.map((tag) => String(tag).trim().toLowerCase()).filter((tag) => tag.length > 0))].sort()
}

function isWaitRowLive(row: WaitRow, atMs: number): boolean {
  if (atMs >= row.deadline_ms) return false
  if (row.state === "detached" && row.reconnect_until_ms !== null && atMs >= row.reconnect_until_ms) return false
  return true
}

/**
 * Persist only placement/display fields from a `PickRequest`. In particular,
 * `boxes.run` spreads `RunRequest` into `PickRequest`, so `command` must never
 * be serialized into `_fleet_wait`.
 */
function serializeWaitRequest(request: PickRequest): string {
  const clean: Record<string, unknown> = {}
  if (request.title !== undefined) clean.title = request.title
  if (request.kind !== undefined) clean.kind = request.kind
  if (request.repos !== undefined) clean.repos = request.repos
  if (request.mode !== undefined) clean.mode = request.mode
  if (request.est_ram_mb !== undefined) clean.est_ram_mb = request.est_ram_mb
  if (request.est_cores !== undefined) clean.est_cores = request.est_cores
  if (request.size !== undefined) clean.size = request.size
  if (request.os !== undefined) clean.os = request.os
  if (request.arch !== undefined) clean.arch = request.arch
  if (request.tags !== undefined) clean.tags = request.tags
  if (request.need_paired !== undefined) clean.need_paired = request.need_paired
  if (request.box !== undefined) clean.box = request.box
  if (request.caller_session !== undefined) clean.caller_session = request.caller_session
  if (request.est_duration_min !== undefined) clean.est_duration_min = request.est_duration_min
  if (request.long !== undefined) clean.long = request.long
  if (request.reserved_free_boxes !== undefined) clean.reserved_free_boxes = request.reserved_free_boxes
  return JSON.stringify(clean)
}

function parseWaitRequest(row: WaitRow): PickRequest {
  let parsed: Record<string, unknown> = {}
  try {
    const value = JSON.parse(row.request_json)
    if (value && typeof value === "object" && !Array.isArray(value)) {
      parsed = value as Record<string, unknown>
    }
  } catch {
    // Fall back to the authoritative columns so a corrupt row cannot break placement.
  }
  return {
    ...(parsed as PickRequest),
    size: row.size,
    mode: row.mode,
    long: row.is_long === 1,
    ...(row.box_key !== null ? { box: row.box_key } : { box: undefined }),
    ...(row.session_id !== null ? { caller_session: row.session_id } : {}),
  }
}

/** Whether a retry may inherit an existing wait ticket's queue position. */
function isWaitCompatible(row: WaitRow, request: PickRequest): boolean {
  if (row.size !== resolveRequestSize(request)) return false
  if (row.mode !== (request.mode ?? "exclusive")) return false
  if ((row.is_long === 1) !== isLongTaskRequest(request)) return false
  if ((row.box_key ?? null) !== (request.box ?? null)) return false
  const stored = parseWaitRequest(row)
  if (normalizeConstraintText(stored.os) !== normalizeConstraintText(request.os)) return false
  if (normalizeConstraintText(stored.arch) !== normalizeConstraintText(request.arch)) return false
  if (Boolean(stored.need_paired) !== Boolean(request.need_paired)) return false
  if ((stored.est_cores ?? null) !== (request.est_cores ?? null)) return false
  if ((stored.est_ram_mb ?? null) !== (request.est_ram_mb ?? null)) return false
  const storedTags = normalizeTags(stored.tags)
  const reqTags = normalizeTags(request.tags)
  if (storedTags.length !== reqTags.length) return false
  for (let i = 0; i < storedTags.length; i++) {
    if (storedTags[i] !== reqTags[i]) return false
  }
  return true
}

function lastGrantFrom(grants: ReadonlyMap<string, number>, size: BoxSize, sessionId: string | null): number {
  if (!sessionId) return 0
  return grants.get(size + "\0" + sessionId) ?? 0
}

/**
 * Fair order: waiting large requests before small ones (a freed large box goes
 * to waiting large work first), then the oldest per-size grant, then strict
 * enqueue order (anonymous waiters are plain FIFO).
 */
function compareFairKey(a: FairKey, b: FairKey): number {
  const sizeA = a.size === "large" ? 0 : 1
  const sizeB = b.size === "large" ? 0 : 1
  if (sizeA !== sizeB) return sizeA - sizeB
  if (a.lastGrant !== b.lastGrant) return a.lastGrant - b.lastGrant
  return a.seq - b.seq
}

function withdrawnResult(reason: string, waitId?: string): PickResult {
  return {
    ok: false,
    box: null,
    selected: null,
    task: null,
    reason,
    ranked: [],
    excluded: [],
    ...(waitId !== undefined ? { wait_id: waitId } : {}),
  }
}

function stoppedResult(retryUntilMs?: number | null): PickResult {
  const retryable = typeof retryUntilMs === "number" && Number.isFinite(retryUntilMs)
  return {
    ok: false,
    box: null,
    selected: null,
    task: null,
    reason: "broker stopped",
    ranked: [],
    excluded: [],
    ...(retryable ? { retryable: true, retry_until_ms: retryUntilMs } : {}),
  }
}

/** Optional timing/budget overrides for background prune and automatic GC (primarily for tests). */
export interface MaintenanceOptions {
  readonly pruneIntervalMs?: number
  readonly gcIntervalMs?: number
  readonly pruneStartupDelayMs?: number
  readonly gcStartupDelayMs?: number
  readonly gcStartupRefreshWaitMs?: number
  readonly pruneBatchSize?: number
  readonly pruneBatchYieldMs?: number
  readonly pruneMaxBatchesPerPass?: number
  readonly pruneContinueDelayMs?: number
  readonly pruneLeaseTtlMs?: number
  readonly gcLeaseTtlMs?: number
  readonly retryDelayMs?: number
}

function resolveNonNegMs(value: number | undefined, fallback: number): number {
  if (typeof value !== "number" || !Number.isFinite(value) || value < 0) return fallback
  return Math.floor(value)
}

function resolvePosInt(value: number | undefined, fallback: number): number {
  if (typeof value !== "number" || !Number.isFinite(value) || value < 1) return fallback
  return Math.floor(value)
}

function clampTimerDelay(ms: number): number {
  if (!Number.isFinite(ms) || ms <= 0) return 0
  return Math.min(MAX_TIMER_DELAY_MS, Math.floor(ms))
}

function remainingIntervalMs(lastSuccessMs: number | null, nowMs: number, intervalMs: number): number {
  if (lastSuccessMs === null) return 0
  const elapsed = nowMs - lastSuccessMs
  if (elapsed >= intervalMs) return 0
  // A large backward clock jump must not starve maintenance indefinitely.
  if (elapsed < -intervalMs) return 0
  return Math.min(intervalMs, intervalMs - elapsed)
}

function leaseRetryDelayMs(expiresAtMs: number, nowMs: number, maxDelayMs: number): number {
  const wait = expiresAtMs - nowMs + 50
  if (!Number.isFinite(wait) || wait <= 0) return Math.min(maxDelayMs, 100)
  return Math.min(maxDelayMs, Math.max(50, wait))
}

export function createBroker(
  opts: PluginOptions & {
    db?: FleetDb
    transport?: BoxTransportRunner
    now?: () => number
    sleep?: (ms: number) => Promise<void>
    /** Optional deterministic id generator for model-based testing (defaults to randomBytes). */
    nextId?: (prefix: "tsk" | "wait") => string
    /** Optional overrides for background retention pruning and automatic GC scheduling. */
    maintenance?: MaintenanceOptions
  } = {},
): FleetBroker {
  const now = opts.now ?? (() => Date.now())
  const sleep = opts.sleep ?? ((ms: number) => Bun.sleep(ms))
  const nextId =
    opts.nextId ??
    ((prefix: "tsk" | "wait") => prefix + "_" + randomBytes(prefix === "tsk" ? 8 : 6).toString("hex"))
  const db = opts.db ?? FleetDb.open(opts.dbPath)
  const transport = opts.transport ?? createDefaultTransport({ serverUrl: opts.serverUrl })
  const poll = opts.poll !== false
  const scanRoots = opts.scanRoots ?? ["~/projects"]
  /** Free workers long tasks must leave for short work. */
  const reservedFreeBoxes = resolveReservedFreeBoxes(opts.reservedFreeBoxes)
  /** How long a detached queue ticket keeps its spot after a stop or reload. */
  const reconnectGraceMs = resolveQueueReconnectGraceMs(opts.queueReconnectGraceMs)
  /** Unique fencing identity for this broker instance's attached wait tickets. */
  const brokerId = "brk_" + randomBytes(8).toString("hex")

  let serverHostname = hostname()
  let lastPollAtMs: number | null = null
  /** When `start()` armed the poller, so a poller that never lands a poll can be reported. */
  let startedAtMs: number | null = null
  let started = false
  let stopped = false

  const listeners = new Set<() => void>()
  const timers: Array<ReturnType<typeof setInterval>> = []
  /** Linux /proc/stat tick memory, per box. */
  const tickBaselines = new Map<string, TickBaseline>()
  /** A probe already running for this box; callers await the same promise. */
  const inFlightA = new Map<string, Promise<void>>()
  /** When the in-flight Tier A probe for a box started, so a stuck one can be evicted. */
  const inFlightASince = new Map<string, number>()
  /** The controller of the in-flight Tier A probe, so an eviction can abort its transport I/O. */
  const inFlightAAbort = new Map<string, AbortController>()
  /** A checkout scan already running for this box; callers await the same promise. */
  const inFlightB = new Map<string, Promise<number>>()
  const pruneIntervalMs = resolvePosInt(opts.maintenance?.pruneIntervalMs, PRUNE_INTERVAL_MS)
  const gcIntervalMs = resolvePosInt(opts.maintenance?.gcIntervalMs, GC_INTERVAL_MS)
  const pruneStartupDelayMs = resolveNonNegMs(opts.maintenance?.pruneStartupDelayMs, PRUNE_STARTUP_DELAY_MS)
  const gcStartupDelayMs = resolveNonNegMs(opts.maintenance?.gcStartupDelayMs, GC_STARTUP_DELAY_MS)
  const gcStartupRefreshWaitMs = resolveNonNegMs(opts.maintenance?.gcStartupRefreshWaitMs, GC_STARTUP_REFRESH_WAIT_MS)
  const pruneBatchSize = resolvePosInt(opts.maintenance?.pruneBatchSize, DEFAULT_PRUNE_BATCH_SIZE)
  const pruneBatchYieldMs = resolveNonNegMs(opts.maintenance?.pruneBatchYieldMs, PRUNE_BATCH_YIELD_MS)
  const pruneMaxBatchesPerPass = resolvePosInt(opts.maintenance?.pruneMaxBatchesPerPass, PRUNE_MAX_BATCHES_PER_PASS)
  const pruneContinueDelayMs = resolveNonNegMs(opts.maintenance?.pruneContinueDelayMs, PRUNE_CONTINUE_DELAY_MS)
  const pruneLeaseTtlMs = resolvePosInt(opts.maintenance?.pruneLeaseTtlMs, PRUNE_LEASE_TTL_MS)
  const gcLeaseTtlMs = resolvePosInt(opts.maintenance?.gcLeaseTtlMs, GC_LEASE_TTL_MS)
  const maintenanceRetryDelayMs = resolvePosInt(opts.maintenance?.retryDelayMs, MAINTENANCE_RETRY_DELAY_MS)

  /** Worktree paths currently being deleted on each box (keyed by box.id). */
  const gcInFlight = new Map<number, Set<string>>()
  /** Per-box queue serializing non-dry GC runs (auto, manual, and low-disk pressure). */
  const gcBoxLocks = new Map<number, Promise<void>>()
  /** Last low-disk pressure GC run per box (keyed by box.id). */
  const lastPressureGcMs = new Map<number, number>()
  /** Background retention prune and automatic GC scheduler state. */
  let maintenanceEpoch = 0
  let maintenanceSeq = 0
  let pruneTimer: ReturnType<typeof setTimeout> | null = null
  let gcTimer: ReturnType<typeof setTimeout> | null = null
  let cancelPruneYield: (() => void) | null = null
  let cancelGcRefreshWait: (() => void) | null = null
  let startupRefresh: Promise<void> | null = null
  let pruneInFlight = false
  let autoGcInFlight = false
  let activePruneLeaseOwner: string | null = null
  /** A smart reaper pass is already running; a 5s tick must not overlap it. */
  let reapInFlight = false
  /** In-flight lease-end cleanups, keyed `boxKey:taskId`, so overlapping paths run the kill script once. */
  const cleanInFlight = new Map<string, Promise<boolean>>()
  /** Shells seen starting on a box and not yet known to have finished, keyed by shell id. */
  const runningShells = new Map<string, RunningShell>()
  /** Live remote shells that arrived before a matching manual lease existed (promoted during reap if still running). */
  const unattachedShells = new Map<string, { id: string; boxKey: string; sessionId: string; startedAtMs: number }>()
  /** Recent shell exits, oldest first, capped at 200: fills the gap while a lineage lookup resolves. */
  const recentExits = new Map<string, RecentExit>()
  /** In-flight remote file/transfer tool calls, keyed by OpenCode tool call id. */
  const inFlightToolCalls = new Map<string, ActiveToolCall>()
  /** In-flight outer Code Mode `execute` calls, keyed by OpenCode tool call id. */
  const activeExecutes = new Map<string, ActiveExecuteCall>()
  /** Recently settled/detached tool call ids so duplicate or late ends never hit a replacement lease. */
  const recentEndedToolCalls = new Set<string>()
  /** Recently finished Code Mode job ids in case a job-end event beats `session.tool.success`. */
  const recentEndedJobs = new Set<string>()
  /** Session parent ids are immutable once a session exists, so results can be cached for the process lifetime. */
  const sessionParentCache = new Map<string, string | null>()
  /** Session titles for `boxes.list`, bounded at SESSION_TITLE_CACHE_MAX entries. */
  const sessionTitleCache = new Map<string, string | null>()
  /** Live in-memory callers attached to durable `_fleet_wait` tickets owned by this broker. */
  const waiters: WaitQueueWaiter[] = []
  /** Hint timer for the earliest expiring detached `_fleet_wait` ticket. */
  let detachedTimer: ReturnType<typeof setTimeout> | null = null
  /** Guards `drainWaitQueue()` against re-entry from `onChange` listeners. */
  let draining = false
  let drainRequested = false

  let counts: ReturnType<FleetDb['changeCounts']> | undefined
  function changeCounts() {
    return counts ??= db.changeCounts()
  }

  function emit(): void {
    counts = undefined
    for (const listener of [...listeners]) {
      try {
        listener()
      } catch {
        // A broken subscriber must never stop the poller.
      }
    }
  }

  /* ---------------------------------------------------------------------- */
  /* Session lineage                                                        */
  /* ---------------------------------------------------------------------- */

  /** Remember a shell's exit until the async lineage check for its creation resolves. */
  function rememberExit(shellId: string, exitCode: number | null, atMs: number): void {
    recentExits.delete(shellId)
    recentExits.set(shellId, { exitCode, atMs })
    while (recentExits.size > 200) {
      const oldest = recentExits.keys().next().value
      if (oldest === undefined) break
      recentExits.delete(oldest)
    }
  }

  /** The parent of a session, cached for the process lifetime (parentID never changes). */
  async function sessionParent(sessionId: string): Promise<string | null> {
    if (sessionParentCache.has(sessionId)) return sessionParentCache.get(sessionId) ?? null
    if (typeof transport.getSessionParent !== "function") return null
    let parent: string | null = null
    try {
      parent = await transport.getSessionParent(sessionId)
    } catch {
      return null
    }
    if (sessionParentCache.size >= 1000) {
      const oldest = sessionParentCache.keys().next().value
      if (oldest !== undefined) sessionParentCache.delete(oldest)
    }
    sessionParentCache.set(sessionId, parent)
    return parent
  }

  /**
   * True when `sessionId` is the owner session or one of its descendants (a
   * subagent's child or grandchild session). Walks the parent chain at most 16
   * levels and stops on a cycle.
   */
  async function isSessionOwnedBy(
    sessionId: string | undefined,
    ownerSession: string | null,
  ): Promise<boolean> {
    if (!sessionId || !ownerSession) return false
    if (sessionId === ownerSession) return true
    if (typeof transport.getSessionParent !== "function") return false

    const seen = new Set<string>()
    let current: string | null = sessionId
    for (let depth = 0; depth < 16; depth++) {
      if (!current || seen.has(current)) return false
      seen.add(current)
      const parent = await sessionParent(current)
      if (!parent) return false
      if (parent === ownerSession) return true
      current = parent
    }
    return false
  }

  // The master is required before any probe or snapshot can reference it.
  db.registerBox(
    {
      key: "local",
      name: hostname(),
      is_master: true,
      transport: "local",
      role: "master",
      scan_roots: scanRoots,
    },
    now(),
  )

  /* ---------------------------------------------------------------------- */
  /* Snapshot / subscribers                                                 */
  /* ---------------------------------------------------------------------- */

  function onChange(listener: () => void): () => void {
    listeners.add(listener)
    return () => {
      listeners.delete(listener)
    }
  }

  function hasTrackedWork(taskId: string): boolean {
    for (const entry of inFlightToolCalls.values()) {
      if (!entry.ended && entry.taskIds.has(taskId)) return true
    }
    for (const entry of runningShells.values()) {
      if (entry.taskId === taskId) return true
    }
    return false
  }

  /** Persist a settled waiter's duration for sizing stats; never alters queue flow. */
  function recordSettledWait(waiter: WaitQueueWaiter, result: PickResult): void {
    const endedAtMs = now()
    const outcome: QueueWaitOutcome = result.ok
      ? "granted"
      : result.reason.startsWith("queue wait timed out")
        ? "timeout"
        : result.reason === "broker stopped"
          ? "stopped"
          : "cancelled"
    const waitedMs =
      typeof result.queued_wait_ms === "number" && Number.isFinite(result.queued_wait_ms)
        ? result.queued_wait_ms
        : Math.max(0, endedAtMs - waiter.enqueuedAtMs)
    try {
      db.recordQueueWait({
        size: waiter.size,
        pinned: Boolean(waiter.request.box),
        outcome,
        enqueuedAtMs: waiter.enqueuedAtMs,
        endedAtMs,
        waitedMs,
      })
    } catch {
      // Sizing telemetry is advisory (e.g. DB already closed during shutdown).
    }
  }

  /** Flat owner view of one active task. */
  function ownerView(task: TaskRow, atMs: number, activeShellTaskIds: ReadonlySet<string>): TaskOwnerView {
    const sessionId = task.owner_session
    const idleSince = Math.max(task.heartbeat_at_ms, task.created_at_ms)
    const isRun = task.shell_id !== null
    const graceMs = (task.grace_sec ?? DEFAULT_GRACE_SEC) * 1000
    const graceRemainingSec =
      isRun || activeShellTaskIds.has(task.id)
        ? null
        : Math.max(0, Math.floor((idleSince + graceMs - atMs) / 1000))
    return {
      task_id: task.id,
      title: task.title,
      kind: task.kind,
      is_long: isLongTaskRequest({ kind: task.kind, mode: task.mode }),
      mode: task.mode,
      status: task.status,
      owner_session: sessionId,
      owner_session_title: sessionId ? (sessionTitleCache.get(sessionId) ?? null) : null,
      created_at_ms: task.created_at_ms,
      claimed_sec: Math.max(0, Math.floor((atMs - task.created_at_ms) / 1000)),
      idle_sec: Math.max(0, Math.floor((atMs - idleSince) / 1000)),
      lease_kind: isRun ? "run" : "pick",
      has_run_shell: task.has_run_shell === 1,
      grace_remaining_sec: graceRemainingSec,
      hung: task.hung_since_ms != null,
      hung_reason: task.hung_reason,
    }
  }

  /**
   * The newest poll timestamp any broker generation on this database wrote.
   * A hot reload replaces the broker but never the shared SQLite file, so a
   * Location whose in-memory clock is frozen still reports real progress.
   */
  function effectiveLastPollAt(): number | null {
    let persisted: number | null = null
    try {
      const raw = db.getMeta("last_poll_at_ms")
      if (raw !== null && raw.trim().length > 0) {
        const parsed = Number(raw)
        if (Number.isFinite(parsed)) persisted = parsed
      }
    } catch {
      persisted = null
    }
    if (lastPollAtMs === null) return persisted
    if (persisted === null) return lastPollAtMs
    return Math.max(lastPollAtMs, persisted)
  }

  /** One owner view: boxes with flat status/claims, wait queue, free capacity and sizing stats. */
  function snapshot(historyLimit?: number, statsWindowMs?: number): FleetSnapshot {
    const atMs = now()
    // Reporting the option instead of the timer is how a stopped poller used to
    // look alive: only armed timers on a started, non-stopped broker count.
    const livePolling = poll && started && !stopped && timers.length > 0
    const effectiveLastPoll = effectiveLastPollAt()
    const pollAgeMs = effectiveLastPoll != null ? Math.max(0, atMs - effectiveLastPoll) : null
    let pollStalled = false
    let pollStallReason: string | null = null
    if (poll) {
      if (!livePolling) {
        pollStalled = true
        pollStallReason = "poll timer stopped"
      } else if (effectiveLastPoll != null && atMs - effectiveLastPoll > POLL_STALL_AFTER_MS) {
        pollStalled = true
        pollStallReason = "last poll " + Math.round((atMs - effectiveLastPoll) / 1000) + "s ago"
      } else if (
        effectiveLastPoll == null &&
        startedAtMs != null &&
        atMs - startedAtMs > POLL_STALL_AFTER_MS
      ) {
        pollStalled = true
        pollStallReason = "no completed poll since start"
      }
    }
    const { snapshot: base, candidates } = db.snapshotWithCandidates({
      serverHostname,
      polling: livePolling,
      lastPollAtMs: effectiveLastPoll,
      intervalMs: TIER_A_INTERVAL_MS,
      historyLimit,
      nowMs: atMs,
    })
    const activeShellTaskIds = new Set<string>()
    for (const entry of runningShells.values()) activeShellTaskIds.add(entry.taskId)
    for (const entry of inFlightToolCalls.values()) {
      if (!entry.ended) for (const id of entry.taskIds) activeShellTaskIds.add(id)
    }
    const sizeByBoxId = new Map<number, BoxSize>()
    const boxes = base.boxes.map((box) => {
      const latest = box.latest
      const size = classifyBoxSize(box.cores, latest?.mem_total ?? box.ram_bytes)
      sizeByBoxId.set(box.id, size)
      return {
        ...box,
        connection: box.connection ?? box.transport,
        load: latest?.load1 ?? null,
        free_ram_mb: latest?.mem_avail != null ? Math.round(latest.mem_avail / (1024 * 1024)) : null,
        claims: box.active_tasks.map((task) => ownerView(task, atMs, activeShellTaskIds)),
        size,
      }
    })
    const waitQueue = listWaitQueue()
    const freeBySize = countFreeWorkersBySize(candidates, {}, atMs)
    const stats = db.getSizingStats({
      nowMs: atMs,
      windowMs: statsWindowMs,
      waitQueue,
      activeShellTaskIds,
      sizeByBoxId,
    })
    return {
      ...base,
      boxes,
      wait_queue: waitQueue,
      reserved_free_boxes: reservedFreeBoxes,
      free_workers: freeBySize.small + freeBySize.large,
      free_workers_by_size: freeBySize,
      stats,
      poll_age_ms: pollAgeMs,
      poll_stalled: pollStalled,
      poll_stall_reason: pollStallReason,
    }
  }

  /** Resolve any session titles the cache lacks, bounded so a slow server never stalls a list. */
  async function refreshSessionTitles(sessionIds: Iterable<string>): Promise<void> {
    if (typeof transport.getSessionTitle !== "function") return
    const missing: string[] = []
    const seen = new Set<string>()
    for (const id of sessionIds) {
      if (!id || seen.has(id) || sessionTitleCache.has(id)) continue
      seen.add(id)
      missing.push(id)
    }
    await Promise.allSettled(
      missing.map(async (id) => {
        let title: string | null = null
        try {
          title = await transport.getSessionTitle!(id)
        } catch {
          title = null
        }
        if (sessionTitleCache.size >= SESSION_TITLE_CACHE_MAX) {
          const oldest = sessionTitleCache.keys().next().value
          if (oldest !== undefined) sessionTitleCache.delete(oldest)
        }
        sessionTitleCache.set(id, title)
      }),
    )
  }

  async function waitWithTimeout(promise: Promise<unknown>, ms: number): Promise<void> {
    let timer: ReturnType<typeof setTimeout> | null = null
    try {
      await Promise.race([
        promise,
        new Promise<void>((resolve) => {
          timer = setTimeout(resolve, ms)
          ;(timer as { unref?: () => void }).unref?.()
        }),
      ])
    } finally {
      if (timer !== null) clearTimeout(timer)
    }
  }

  async function snapshotWithTitles(historyLimit?: number, statsWindowMs?: number): Promise<FleetSnapshot> {
    try {
      const ids = new Set<string>()
      for (const task of db.listTasks({ activeOnly: true })) {
        if (task.owner_session) ids.add(task.owner_session)
      }
      for (const entry of listWaitQueue()) {
        if (entry.session_id) ids.add(entry.session_id)
      }
      if (ids.size > 0) await waitWithTimeout(refreshSessionTitles(ids), SNAPSHOT_TITLE_TIMEOUT_MS)
    } catch {
      // Titles are cosmetic: boxes.list must never fail on a slow server.
    }
    return snapshot(historyLimit, statsWindowMs)
  }

  function getSnapshot(historyLimit?: number, statsWindowMs?: number): FleetSnapshot {
    return snapshot(historyLimit, statsWindowMs)
  }

  /* ---------------------------------------------------------------------- */
  /* Registration                                                           */
  /* ---------------------------------------------------------------------- */

  function register(input: RegisterBoxInput): BoxRow {
    const box = db.registerBox(input, now())
    emit()
    drainWaitQueue()
    return box
  }

  function remove(key: string): boolean {
    const removed = db.removeBox(key)
    if (removed) emit()
    return removed
  }

  function setState(key: string, state: BoxState): BoxRow | null {
    const box = db.setBoxState(key, state, now())
    if (box) emit()
    // Re-activating a worker that still owes cleanup: sweep it in the
    // background rather than leaving it stuck behind the needs_clean gate.
    if (box && state === "active" && box.needs_clean === 1 && isOnline(box, now())) {
      void cleanExpiredBox(box).catch(() => {})
    }
    if (box && state === "active") drainWaitQueue()
    return box
  }

  function importBoxesFile(filePath: string): number {
    let count = 0
    for (const input of parseBoxesFile(filePath)) {
      try {
        db.registerBox(input, now())
        count += 1
      } catch {
        // One malformed entry must not block the rest of the file.
      }
    }
    if (count > 0) emit()
    return count
  }

  /* ---------------------------------------------------------------------- */
  /* Tier A / Tier B probes                                                 */
  /* ---------------------------------------------------------------------- */

  function recordProbe(box: BoxRow, result: TierAResult, atMs: number): void {
    let cpuPct: number | null = result.cpuPercent ?? null

    // Linux reports cumulative ticks; derive busy% from the per-box baseline.
    if (result.cpuActive !== undefined && result.cpuTotal !== undefined) {
      const current: TickBaseline = { at: atMs, active: result.cpuActive, total: result.cpuTotal }
      const measured = cpuPercent(tickBaselines.get(box.key), current)
      tickBaselines.set(box.key, current)
      if (measured !== undefined) cpuPct = measured
    }

    db.insertLoadSample({
      box_id: box.id,
      at_ms: atMs,
      load1: result.load1 ?? null,
      load5: result.load5 ?? null,
      load15: result.load15 ?? null,
      cpu_pct: cpuPct,
      mem_used: result.memUsed ?? null,
      mem_avail: result.memAvail ?? null,
      mem_total: result.memTotal ?? null,
      pressure: result.pressure ?? null,
      psi_some: result.psiSome ?? null,
      psi_full: result.psiFull ?? null,
      disk_free: result.diskFree ?? null,
      disk_total: result.diskTotal ?? null,
      ext_claims: result.extClaims ?? 0,
    })

    db.updateBoxDiscovery(
      box.key,
      {
        cores: result.cores,
        ram_bytes: result.memTotal,
        disk_bytes: result.diskTotal,
        boot_id: result.bootId,
        machine_uid: result.machineUid,
        home_dir: result.homeDir,
        os: result.os,
        arch: result.arch,
      },
      atMs,
    )
  }

  function shouldScanRepos(box: BoxRow, repos: boolean | undefined, atMs: number, named: boolean): boolean {
    // The master hosts the OpenCode server, so its checkouts are only scanned on explicit request.
    if (isMasterBox(box) && !(named && repos === true)) return false
    if (repos === true) return true
    if (box.last_repo_scan_ms === null) return true
    return atMs - box.last_repo_scan_ms >= TIER_B_INTERVAL_MS
  }

  function refreshRepos(boxKey: string, targetPath?: string): Promise<number> {
    // Two scans of the same box would both replace/upsert the same inventory.
    // Returning the running promise makes callers (release, manual refresh)
    // wait for the real result instead of getting an immediate 0.
    const running = inFlightB.get(boxKey)
    if (running) return running

    const box = db.getBox(boxKey)
    if (!box) return Promise.reject(new Error("Unknown box " + boxKey))

    const scan = runRepoScan(box, targetPath)
    inFlightB.set(boxKey, scan)
    const clear = (): void => {
      if (inFlightB.get(boxKey) === scan) inFlightB.delete(boxKey)
    }
    void scan.then(clear, clear)
    return scan
  }

  async function runRepoScan(box: BoxRow, targetPath?: string): Promise<number> {
    const output = await transport.runOnBox(box, buildTierBScript(box.scan_roots, targetPath), { timeoutMs: targetPath ? 15_000 : 60_000 })
    const entries = parseTierB(output)
    const atMs = now()

    if (targetPath) {
      for (const entry of entries) {
        db.upsertCheckout({
          box_id: box.id,
          path: entry.path,
          common_git_dir: entry.common_git_dir,
          repo_slug: entry.repo_slug,
          remote_url: entry.remote_url,
          branch: entry.branch,
          head_sha: entry.head_sha,
          dirty: entry.dirty,
          dirty_count: entry.dirty_count,
          is_worktree: entry.is_worktree,
          owner_session: null,
          checked_at_ms: atMs,
        })
      }
    } else {
      db.replaceBoxCheckouts(
        box.id,
        entries.map((entry) => ({
          path: entry.path,
          common_git_dir: entry.common_git_dir,
          repo_slug: entry.repo_slug,
          remote_url: entry.remote_url,
          branch: entry.branch,
          head_sha: entry.head_sha,
          dirty: entry.dirty,
          dirty_count: entry.dirty_count,
          is_worktree: entry.is_worktree,
          owner_session: null,
          checked_at_ms: atMs,
        })),
        atMs,
        gcInFlight.get(box.id),
      )
    }

    emit()
    return entries.length
  }

  async function refresh(opts: {
    boxKey?: string
    repos?: boolean
    targetPath?: string
  } = {}): Promise<{ probed: number; errors: number }> {
    const atMs = now()

    // Paired machines are discovered from the OpenCode server, then only the
    // online ones are ever contacted (offline/unpaired stay registered but idle).
    let onlinePaired: Set<string> | null = null
    if (opts.boxKey === undefined) {
      try {
        const machines = await transport.listPairedMachines()
        onlinePaired = new Set<string>()
        for (const machine of machines) {
          const status = machine.status
          // Leave name/os/arch untouched here: re-discovery must never clear
          // what a previous probe learned or overwrite a user's custom name.
          db.registerBox(
            {
              key: machine.id,
              transport: "paired",
              address: machine.id,
            },
            atMs,
          )
          // RegisterBoxInput carries no connection fields; discovery owns them.
          const discovery: {
            os?: string
            arch?: string
            worker_version?: string
            connection_type: string | null
            connection_path: string | null
            connection_rtt_ms: number | null
          } = {
            connection_type: status.connection?.type ?? null,
            connection_path: status.connection?.route?.path ?? null,
            connection_rtt_ms: status.connection?.route?.rtt ?? null,
          }
          if (status.type === "online") {
            if (status.os !== undefined && status.os !== null) discovery.os = status.os
            if (status.arch !== undefined && status.arch !== null) discovery.arch = status.arch
            if (status.version !== undefined && status.version !== null) discovery.worker_version = status.version
            onlinePaired.add(machine.id)
          }
          db.updateBoxDiscovery(machine.id, discovery, atMs)
        }
      } catch {
        onlinePaired = new Set<string>()
      }
    }

    // One server-info lookup updates the master's display name for snapshots.
    try {
      const info = await transport.getServerInfo()
      if (info && typeof info.hostname === "string" && info.hostname.length > 0) {
        serverHostname = info.hostname
        db.updateBoxDiscovery("local", { name: info.hostname }, atMs)
      }
    } catch {
      // Server info is cosmetic; a failure must not stop the probe pass.
    }

    const boxes = db.listBoxes().filter((box) => opts.boxKey === undefined || box.key === opts.boxKey)
    const targets = boxes.filter((box) => {
      if (box.state === "disabled" || box.state === "retired") return false
      if (box.transport === "local") return true
      if (box.transport === "paired") {
        // A direct boxKey refresh is an explicit request even without discovery.
        return onlinePaired === null ? box.state === "active" : onlinePaired.has(box.key)
      }
      return box.state === "active"
    })

    let probed = 0
    let errors = 0
    const machineUids: Array<{ boxKey: string; machineUid: string }> = []

    const runBoxProbe = async (box: BoxRow, ac: AbortController): Promise<void> => {
      probed += 1
      try {
        const output = await transport.runOnBox(box, TIER_A_SCRIPT, { signal: ac.signal })
        const result = parseTierA(output)
        // A probe that returns nothing at all is a failure, not a healthy box
        // with a 0.00 load: record it so the snapshot shows the real error.
        if (!result.os && result.load1 === undefined) throw new Error("Empty Tier A probe output")
        recordProbe(box, result, atMs)
        if (result.machineUid) machineUids.push({ boxKey: box.key, machineUid: result.machineUid })
        // A box that just came online serves waiters now, not after this
        // tick's slowest probe settles (up to the 45 s stall eviction).
        drainWaitQueue()

        // Low disk pressure kicks off a GC in the background; Tier A never waits on it.
        const freshBox = db.getBox(box.key) ?? box
        if (
          result.diskFree != null &&
          result.diskFree < GC_LOW_DISK_BYTES &&
          isGcEnabled(freshBox) &&
          atMs - (lastPressureGcMs.get(freshBox.id) ?? 0) >= GC_PRESSURE_COOLDOWN_MS
        ) {
          lastPressureGcMs.set(freshBox.id, atMs)
          void clean({ box: freshBox.key, dry_run: false, low_disk: true }).catch(() => {})
        }

        // Tier B runs right after this box's Tier A, so boxes still scan in
        // parallel while one slow checkout scan never delays the others. A
        // periodic tick (no explicit `repos`) never waits on a checkout scan:
        // a slow git walk must not hold this box in `inFlightA`.
        if (shouldScanRepos(box, opts.repos, atMs, opts.boxKey !== undefined)) {
          if (opts.repos === undefined) {
            void refreshRepos(box.key, opts.targetPath).catch(() => {
              // The next tick retries; a scan failure is not a probe failure.
            })
          } else {
            try {
              await refreshRepos(box.key, opts.targetPath)
            } catch (error) {
              errors += 1
              db.updateBoxDiscovery(box.key, { last_error: errorMessage(error) }, atMs)
            }
          }
        }
      } catch (error) {
        // An evicted probe was already reported by the refresh that evicted it;
        // its abort rejection must not overwrite that reason.
        if (ac.signal.aborted) return
        errors += 1
        db.updateBoxDiscovery(box.key, { last_error: errorMessage(error) }, atMs)
      }
    }

    // allSettled, not all: one box whose probe throws must never freeze the
    // poll timestamp for the whole fleet (that is how the poller silently died).
    await Promise.allSettled(
      targets.map(async (box) => {
        const running = inFlightA.get(box.key)
        if (running) {
          const since = inFlightASince.get(box.key) ?? atMs
          if (atMs - since < POLL_STALL_AFTER_MS) {
            // A concurrent refresh is already probing this box; wait for it
            // instead of starting a second probe or counting it twice.
            await running
            return
          }
          // The probe has been in flight for three ticks: abort it, drop it
          // from the dedupe map and start a fresh one, so a transport that
          // never answers cannot wedge this box (and every later tick) forever.
          try {
            inFlightAAbort.get(box.key)?.abort()
          } catch {
            // An already-aborted controller is harmless.
          }
          inFlightA.delete(box.key)
          inFlightASince.delete(box.key)
          inFlightAAbort.delete(box.key)
          try {
            db.updateBoxDiscovery(box.key, { last_error: STALLED_PROBE_ERROR }, atMs)
          } catch {
            // Recording the eviction is best effort; the fresh probe still runs.
          }
        }

        const ac = new AbortController()
        inFlightASince.set(box.key, atMs)
        inFlightAAbort.set(box.key, ac)
        const probe = runBoxProbe(box, ac)
        inFlightA.set(box.key, probe)
        const clear = (): void => {
          // Identity check: an evicted probe finishing late must not clear the
          // maps now owned by a fresh probe for the same box.
          if (inFlightA.get(box.key) === probe) {
            inFlightA.delete(box.key)
            inFlightASince.delete(box.key)
            inFlightAAbort.delete(box.key)
          }
        }
        void probe.then(clear, clear)
        await probe
      }),
    )

    // A clone/linked box reports the master's machine id: flag it so the UI
    // explains why it is not real capacity. Done after all probes so the
    // master's uid is known regardless of completion order.
    const masterUid = db.getBox("local")?.machine_uid ?? null
    if (masterUid) {
      for (const entry of machineUids) {
        if (entry.boxKey === "local") continue
        if (entry.machineUid === masterUid) {
          db.updateBoxDiscovery(entry.boxKey, { last_error: "same machine as master" }, atMs)
        }
      }
    }

    lastPollAtMs = now()
    // Persist across broker generations: a hot reload must not reset liveness,
    // and older Locations read this value through their live broker proxy.
    try {
      db.setMeta("last_poll_at_ms", String(lastPollAtMs), lastPollAtMs)
    } catch {
      // A meta write failure must not fail the poll pass.
    }
    // Tier A probes just landed: a box that comes back online can serve waiters.
    drainWaitQueue()
    if (probed > 0 || errors > 0) emit()
    return { probed, errors }
  }

  /* ---------------------------------------------------------------------- */
  /* Managed worktree GC                                                    */
  /* ---------------------------------------------------------------------- */

  function runSerializedBoxClean<T>(boxId: number, fn: () => Promise<T>): Promise<T> {
    const prev = gcBoxLocks.get(boxId) ?? Promise.resolve()
    let release!: () => void
    const gate = new Promise<void>((resolve) => {
      release = resolve
    })
    const tail = prev.then(
      () => gate,
      () => gate,
    )
    gcBoxLocks.set(boxId, tail)
    return prev.then(fn, fn).finally(() => {
      release()
      if (gcBoxLocks.get(boxId) === tail) gcBoxLocks.delete(boxId)
    })
  }

  /**
   * With no leases, a Linux worker should be holding nothing at all. Sweep
   * stray task slices, labeled containers and proxy sockets best-effort.
   * Fleet-wide/automatic callers respect `isGcEnabled(box)` just like `cleanBox`.
   */
  async function sweepIdleLinuxBox(box: BoxRow, explicitlyNamed: boolean): Promise<void> {
    if (isMasterBox(box)) return
    if (!explicitlyNamed && !isGcEnabled(box)) return
    if ((box.os ?? "").toLowerCase() !== "linux") return
    if (db.getActiveTaskIds(box.id).size > 0) return
    try {
      await transport.runOnBox(box, buildIdleBoxSweepScript(), { timeoutMs: 15_000 })
    } catch {
      // A best-effort sweep must never fail the clean pass.
    }
  }

  async function cleanBox(
    box: BoxRow,
    request: CleanRequest,
    dryRun: boolean,
    shouldAbort?: () => boolean,
  ): Promise<CleanBoxResult> {
    const explicitlyNamed = request.box !== undefined && request.box === box.key
    const master = isMasterBox(box)
    if (master || (!explicitlyNamed && !isGcEnabled(box))) {
      return {
        box_key: box.key,
        skipped_box: master ? "master box" : "gc disabled (os=" + (box.os ?? "unknown") + ")",
        dry_run: dryRun,
        removed: 0,
        caches_evicted: false,
        bytes_reclaimed: null,
        disk_free_before: null,
        disk_free_after: null,
        items: [],
      }
    }

    const root = box.scan_roots[0] ?? "~/projects"
    const scanOutput = await transport.runOnBox(box, buildWorktreeListScript(root), { timeoutMs: 30_000 })
    if (shouldAbort?.()) {
      return {
        box_key: box.key,
        skipped_box: "aborted",
        dry_run: dryRun,
        removed: 0,
        caches_evicted: false,
        bytes_reclaimed: null,
        disk_free_before: null,
        disk_free_after: null,
        items: [],
      }
    }
    const scanned = parseWorktreeList(scanOutput)
    const diskFreeBytes = scanned.diskFreeBytes

    const checkoutsByPath = new Map<string, CheckoutRow>()
    for (const checkout of db.listCheckouts({ boxKey: box.key })) checkoutsByPath.set(checkout.path, checkout)

    const plan = planBoxClean({
      wtRoot: scanned.wtRoot,
      entries: scanned.entries,
      checkoutsByPath,
      activeLockedPaths: db.getActiveLockedPaths(box.id),
      activeTaskIds: db.getActiveTaskIds(box.id),
      taskMetaByPath: db.getLastTaskMetaForPaths(box.id),
      diskFreeBytes,
      nowMs: now(),
      repoFilter: request.repo,
      olderThanMs: request.older_than_hours != null ? request.older_than_hours * 3_600_000 : undefined,
      force: request.force,
      lowDisk: request.low_disk,
    })

    if (dryRun) {
      return {
        box_key: box.key,
        dry_run: true,
        removed: 0,
        caches_evicted: false,
        bytes_reclaimed: null,
        disk_free_before: diskFreeBytes,
        disk_free_after: diskFreeBytes,
        items: plan.items,
      }
    }

    const evictCaches = Boolean(
      request.low_disk && diskFreeBytes != null && diskFreeBytes < GC_CACHE_EVICT_BYTES,
    )
    if (plan.toRemove.length === 0 && !evictCaches) {
      // Only clear needs_clean after sweeping any expired task slices, proxies
      // and unlabelled containers — never before the process/cgroup sweep runs.
      if (box.needs_clean === 1) {
        await cleanExpiredBox(box)
      }
      return {
        box_key: box.key,
        dry_run: false,
        removed: 0,
        caches_evicted: false,
        bytes_reclaimed: null,
        disk_free_before: diskFreeBytes,
        disk_free_after: diskFreeBytes,
        items: plan.items,
      }
    }

    const paths = plan.toRemove.map((entry) => entry.path)
    const inFlight = gcInFlight.get(box.id) ?? new Set<string>()
    gcInFlight.set(box.id, inFlight)

    // Remove inventory rows before touching the disk: a Tier B scan racing the
    // delete must not resurrect a checkout that is about to disappear.
    for (const checkoutPath of paths) {
      inFlight.add(checkoutPath)
      db.deleteCheckout(box.id, checkoutPath)
    }

    try {
      const removeOutput = await transport.runOnBox(
        box,
        buildWorktreeRemoveScript(root, paths, plan.commonDirs, { evictCaches }),
        { timeoutMs: 60_000 },
      )
      let parsed = parseWorktreeRemoveOutput(removeOutput)
      let cachesEvicted = parsed.cachesEvicted
      let diskAfter = parsed.diskFreeAfter

      if (request.low_disk && diskAfter != null && diskAfter < GC_CACHE_EVICT_BYTES && !cachesEvicted) {
        const evictOutput = await transport.runOnBox(
          box,
          buildWorktreeRemoveScript(root, [], [], { evictCaches: true }),
          { timeoutMs: 60_000 },
        )
        const evicted = parseWorktreeRemoveOutput(evictOutput)
        cachesEvicted = cachesEvicted || evicted.cachesEvicted
        diskAfter = evicted.diskFreeAfter ?? diskAfter
        parsed = {
          removed: parsed.removed,
          skippedProc: [...parsed.skippedProc, ...evicted.skippedProc],
          cachesEvicted,
          diskFreeBefore: parsed.diskFreeBefore,
          diskFreeAfter: diskAfter,
          bytesReclaimed: null,
        }
      }

      const removed = new Set(parsed.removed)
      const skipped = new Set(parsed.skippedProc)
      const items = plan.items.map((item) => {
        if (item.action !== "remove") return item
        if (removed.has(item.path)) return { ...item, action: "removed" as const }
        if (skipped.has(item.path)) return { ...item, action: "skip" as const, reason: "active_process" as const }
        return item
      })
      const bytesReclaimed =
        parsed.diskFreeBefore != null && diskAfter != null
          ? Math.max(0, diskAfter - parsed.diskFreeBefore)
          : null

      // Only clear needs_clean after sweeping any expired task slices, proxies
      // and unlabelled containers — worktree GC alone does not kill processes.
      if (box.needs_clean === 1 && !shouldAbort?.()) {
        await cleanExpiredBox(box)
      }

      return {
        box_key: box.key,
        dry_run: false,
        removed: parsed.removed.length,
        caches_evicted: cachesEvicted,
        bytes_reclaimed: bytesReclaimed,
        disk_free_before: parsed.diskFreeBefore,
        disk_free_after: diskAfter,
        items,
      }
    } finally {
      for (const checkoutPath of paths) inFlight.delete(checkoutPath)
      if (inFlight.size === 0) gcInFlight.delete(box.id)
      emit()
    }
  }

  async function clean(request: CleanRequest = {}): Promise<CleanResult> {
    const dryRun = request.dry_run !== false
    const targets =
      request.box !== undefined
        ? (() => {
            const box = db.getBox(String(request.box))
            return box ? [box] : []
          })()
        : db.listBoxes()

    const boxes: CleanBoxResult[] = []
    for (const box of targets) {
      try {
        const result = dryRun
          ? await cleanBox(box, request, true)
          : await runSerializedBoxClean(box.id, () => cleanBox(box, request, false))
        boxes.push(result)
      } catch (error) {
        boxes.push({
          box_key: box.key,
          dry_run: dryRun,
          removed: 0,
          caches_evicted: false,
          bytes_reclaimed: null,
          disk_free_before: null,
          disk_free_after: null,
          items: [],
          error: errorMessage(error),
        })
      }
    }

    if (!dryRun) {
      for (const box of targets) {
        const explicitlyNamed = request.box !== undefined && request.box === box.key
        await runSerializedBoxClean(box.id, () => sweepIdleLinuxBox(box, explicitlyNamed))
      }
    }

    let totalRemoved = 0
    let totalBytes = 0
    for (const box of boxes) {
      totalRemoved += box.removed
      if (box.bytes_reclaimed != null && box.bytes_reclaimed > 0) totalBytes += box.bytes_reclaimed
    }
    return { dry_run: dryRun, total_removed: totalRemoved, total_bytes_reclaimed: totalBytes, boxes }
  }

  /* ---------------------------------------------------------------------- */
  /* Placement                                                              */
  /* ---------------------------------------------------------------------- */

  function existingLiveClaimInTx(request: PickRequest): PickResult | null {
    const claimKey = normalizeOptionalKey(request.claim_key)
    if (!claimKey) return null
    const existing = db.getTaskByClaimKey(claimKey)
    const live = existing !== null && (existing.status === "claimed" || existing.status === "running")
    // A pinned retry only matches the live claim on that exact box. A
    // finished claim, or one on another box, is a new claim (db.claimTask
    // frees the stale key inside this transaction).
    const boxMatches = !request.box || existing?.box_key === request.box
    if (!existing || !live || !boxMatches) return null
    return {
      ok: true,
      box: existing.box_key,
      selected: null,
      task: existing,
      existing_claim: true,
      reason: "existing claim for claim_key",
      ranked: [],
      excluded: [],
    }
  }

  function resolveWaitTicketInTx(request: PickRequest, atMs: number, allowMutate: boolean): WaitTicketResolution {
    const callerSession = request.caller_session ?? null
    const waitId = normalizeOptionalKey(request.wait_id)
    const claimKey = normalizeOptionalKey(request.claim_key)

    if (waitId !== null) {
      const row = db.getWait(waitId)
      if (!row || !isWaitRowLive(row, atMs)) {
        if (row && allowMutate) db.deleteWait(row.id)
        return {
          kind: "reject",
          result: withdrawnResult(
            "queue wait " + waitId + " is no longer active (expired, withdrawn, or already granted); retry without wait_id to enqueue again",
            waitId,
          ),
        }
      }
      if ((row.session_id ?? null) !== callerSession) {
        return {
          kind: "reject",
          result: withdrawnResult("queue wait " + waitId + " belongs to another session", waitId),
        }
      }
      if (claimKey !== null && (row.claim_key ?? null) !== claimKey) {
        return {
          kind: "reject",
          result: withdrawnResult("queue wait " + waitId + " does not match claim_key", waitId),
        }
      }
      if (!isWaitCompatible(row, request)) {
        return {
          kind: "reject",
          result: withdrawnResult("queue wait " + waitId + " does not match request placement constraints", waitId),
        }
      }
      return { kind: "resume", row }
    }

    if (claimKey !== null) {
      const row = db.getWaitByClaimKey(claimKey)
      if (!row) return { kind: "none" }
      if (!isWaitRowLive(row, atMs)) {
        // Free the expired row's unique claim_key; any stale local waiter still
        // settles with a timeout because drainWaitQueue checks deadlineMs first.
        if (allowMutate) db.deleteWait(row.id)
        return { kind: "none" }
      }
      if ((row.session_id ?? null) !== callerSession) {
        return {
          kind: "reject",
          result: withdrawnResult("claim_key is already queued by another session"),
        }
      }
      if (!isWaitCompatible(row, request)) {
        return { kind: "replace_claim_key", row }
      }
      return { kind: "resume", row }
    }

    return { kind: "none" }
  }

  /**
   * Virtually reserve one eligible box for each live detached exclusive waiter
   * strictly ahead of `request` in fair order. Detached tickets are never
   * granted a lease (no ghost grants); they only prevent later callers from
   * jumping ahead during the bounded reconnect grace window.
   */
  function heldBoxesForDetached(
    candidates: readonly BoxCandidate[],
    liveWaits: readonly WaitRow[],
    request: PickRequest,
    selfWait: WaitRow | null,
    atMs: number,
    hasLargeWaiter: boolean,
  ): Map<number, string> {
    const held = new Map<number, string>()
    if ((request.mode ?? "exclusive") !== "exclusive") return held
    const detached = liveWaits.filter(
      (row) => row.state === "detached" && row.mode === "exclusive" && row.id !== selfWait?.id,
    )
    if (detached.length === 0) return held

    // Simulate per-(size, session) grant rotation as each detached waiter holds
    // a box so two detached waits from session A (A1, A2) cannot both hold free
    // boxes ahead of session B (B1) when two boxes are free.
    const simGrants = new Map(db.getWaitGrantMap())
    let simGrantSeq = 0
    for (const seq of simGrants.values()) {
      if (seq > simGrantSeq) simGrantSeq = seq
    }
    const callerSize = resolveRequestSize(request)
    const callerSession = request.caller_session ?? null
    const callerSeq = selfWait ? selfWait.seq : Number.POSITIVE_INFINITY
    const pending = [...detached]

    while (pending.length > 0) {
      const callerKey: FairKey = {
        size: callerSize,
        lastGrant: lastGrantFrom(simGrants, callerSize, callerSession),
        seq: callerSeq,
      }
      let bestIndex = 0
      let bestKey: FairKey = {
        size: pending[0].size,
        lastGrant: lastGrantFrom(simGrants, pending[0].size, pending[0].session_id),
        seq: pending[0].seq,
      }
      for (let i = 1; i < pending.length; i++) {
        const candidateKey: FairKey = {
          size: pending[i].size,
          lastGrant: lastGrantFrom(simGrants, pending[i].size, pending[i].session_id),
          seq: pending[i].seq,
        }
        if (compareFairKey(candidateKey, bestKey) < 0) {
          bestIndex = i
          bestKey = candidateKey
        }
      }
      if (compareFairKey(bestKey, callerKey) >= 0) break
      const [row] = pending.splice(bestIndex, 1)
      if (row.claim_key) {
        const existing = db.getTaskByClaimKey(row.claim_key)
        const live = existing !== null && (existing.status === "claimed" || existing.status === "running")
        if (live && (!row.box_key || existing.box_key === row.box_key)) continue
      }
      const remaining = held.size === 0 ? candidates : candidates.filter((c) => !held.has(c.box.id))
      if (remaining.length === 0) break
      const waitReq = parseWaitRequest(row)
      const ranked = rankBoxes(remaining, {
        ...waitReq,
        reserved_free_boxes: waitReq.reserved_free_boxes ?? reservedFreeBoxes,
        large_waiter_pending: hasLargeWaiter,
        now_ms: atMs,
      }).ranked
      if (ranked.length > 0) {
        held.set(ranked[0].box_id, row.id)
        simGrantSeq += 1
        if (row.session_id) simGrants.set(row.size + "\0" + row.session_id, simGrantSeq)
      }
    }
    return held
  }

  /** Rank and (unless `dry_run`) claim a box; caller must hold `BEGIN IMMEDIATE`. */
  function pickInTx(
    request: PickRequest,
    atMs: number,
    selfWait: WaitRow | null,
  ): { result: PickResult; claimed: boolean } {
    // Expired leases are never freed here: only reapTasks() may expire a
    // claim, and only after it checks the box for a live process. Expiring
    // blind would let a second task clobber a still-running one (worker-8).
    const existing = existingLiveClaimInTx(request)
    if (existing) return { result: existing, claimed: false }

    const candidates = db.listCandidates().map((candidate) => {
      const deleting = gcInFlight.get(candidate.box.id)
      if (!deleting || deleting.size === 0) return candidate
      // A worktree being deleted must never be ranked as reusable.
      return { ...candidate, checkouts: candidate.checkouts.filter((checkout) => !deleting.has(checkout.path)) }
    })
    const liveWaits = db.listWaits().filter((row) => isWaitRowLive(row, atMs))
    const hasLargeWaiter = liveWaits.some((row) => row.size === "large" && row.id !== selfWait?.id)
    const heldByBoxId = heldBoxesForDetached(candidates, liveWaits, request, selfWait, atMs, hasLargeWaiter)
    const available = heldByBoxId.size === 0 ? candidates : candidates.filter((c) => !heldByBoxId.has(c.box.id))

    const { ranked, excluded: rawExcluded } = rankBoxes(available, {
      ...request,
      reserved_free_boxes: request.reserved_free_boxes ?? reservedFreeBoxes,
      // A small pick must not steal a free large box while a large request
      // waits; a large pick ignores the hint (it only wants large boxes).
      large_waiter_pending: request.large_waiter_pending ?? hasLargeWaiter,
      now_ms: atMs,
    })
    const excluded: ExcludedBox[] = [...rawExcluded]
    if (heldByBoxId.size > 0) {
      for (const candidate of candidates) {
        const holder = heldByBoxId.get(candidate.box.id)
        if (!holder) continue
        excluded.push({
          box_key: candidate.box.key,
          reason:
            request.box && candidate.box.key !== request.box
              ? "not pinned box"
              : "held for reconnecting queued waiter " + holder,
        })
      }
    }

    if (ranked.length === 0) {
      // Check full (unfiltered) candidates so a temporarily held pinned box is
      // never misreported as unregistered/unsatisfiable, while a real hardware
      // mismatch still fails fast.
      const permanent = pinnedUnsatisfiableReason(candidates, request)
      if (permanent !== null) {
        return {
          result: {
            ok: false,
            box: null,
            selected: null,
            task: null,
            unsatisfiable: true,
            reason: permanent,
            ranked: [],
            excluded,
          },
          claimed: false,
        }
      }
      return {
        result: {
          ok: false,
          box: null,
          selected: null,
          task: null,
          reason: buildNoBoxReason(excluded, request.box),
          ranked: [],
          excluded,
        },
        claimed: false,
      }
    }

    // ranked[0] is the best worker even when every worker is busy
    // (admissible=false); the master can never appear here.
    const winner = ranked[0]

    if (request.dry_run) {
      return {
        result: {
          ok: true,
          box: winner.box_key,
          selected: winner,
          task: null,
          reason: winner.summary,
          ranked,
          excluded,
        },
        claimed: false,
      }
    }

    const mode = request.mode ?? "exclusive"
    const repos = request.repos ?? []
    const taskId = nextId("tsk")
    const winnerBox = db.getBoxById(winner.box_id)
    // Tier B checkout paths are canonical (absolute); expand the scan root
    // the same way so a planned worktree path is real, not a literal "~/".
    const homeDir = winnerBox?.home_dir ?? deriveHomeDir(winner.repo_matches)
    const root = expandHomePath(winnerBox?.scan_roots[0] ?? "~/projects", homeDir)
    const assignedPaths: Array<string | null> = winner.repo_matches.map((match) => {
      if (!match.needs_worktree) return match.checkout_path
      return managedWorktreePath(root, normalizeRepoSlug(match.repo), taskId)
    })
    const claim = db.claimTask({
      id: taskId,
      boxId: winner.box_id,
      title: request.title || "task",
      kind: request.kind ?? null,
      ownerSession: request.caller_session ?? null,
      ownerAgent: request.caller_agent ?? null,
      mode,
      estRamBytes: Math.round((request.est_ram_mb ?? 0) * 1024 * 1024),
      estCores: request.est_cores ?? (mode === "readonly" ? 0.25 : 1),
      graceSec: request.grace_sec ?? DEFAULT_GRACE_SEC,
      claimKey: normalizeOptionalKey(request.claim_key),
      repos: winner.repo_matches.map((match, idx) => ({
        repoSlug: match.repo,
        checkoutPath: assignedPaths[idx],
        targetCommit: repos[idx]?.commit ?? null,
        targetBranch: repos[idx]?.branch ?? null,
        mode: repos[idx]?.mode ?? mode,
      })),
      nowMs: atMs,
    })

    // The lease that SQLite committed is authoritative, not the ranking that
    // proposed it. A retry can return an existing live claim (possibly on a
    // different box than `winner`), so every reported field is derived from
    // this exact row.
    const committed = db.getTask(claim.task.id) ?? claim.task
    if (committed.status !== "claimed" && committed.status !== "running") {
      throw new Error(
        `pick committed task ${committed.id} is ${committed.status}, not a live lease`,
      )
    }
    let selected: RankedBox | null
    if (committed.box_id === winner.box_id && committed.box_key === winner.box_key) {
      selected = {
        ...winner,
        box_id: committed.box_id,
        box_key: committed.box_key,
        repo_matches: winner.repo_matches.map((match, idx) => ({
          ...match,
          checkout_path: assignedPaths[idx],
        })),
      }
    } else {
      // `claim.existing` answered with a live task on another box: never
      // report `winner`'s box as if it held that lease.
      selected = ranked.find((row) => row.box_id === committed.box_id) ?? null
    }
    return {
      result: {
        ok: true,
        box: committed.box_key,
        selected,
        task: committed,
        existing_claim: claim.existing,
        reason: winner.admissible
          ? winner.summary
          : "all workers busy; picked least-contended: " + winner.summary,
        ranked,
        excluded,
      },
      claimed: !claim.existing,
    }
  }

  function releaseReplacedClaimKeyInTx(
    row: WaitRow,
    atMs: number,
  ): { deletedDetached: boolean; clearedWaitId: string | null } {
    if (row.state === "detached") {
      db.deleteWait(row.id)
      return { deletedDetached: true, clearedWaitId: null }
    }
    db.clearWaitClaimKey(row.id, atMs)
    return { deletedDetached: false, clearedWaitId: row.id }
  }

  function removeSatisfiedClaimWaitInTx(
    request: PickRequest,
    existingBoxKey: string | null | undefined,
  ): { removedId: string | null; deletedDetached: boolean } {
    const claimKey = normalizeOptionalKey(request.claim_key)
    if (!claimKey) return { removedId: null, deletedDetached: false }
    const row = db.getWaitByClaimKey(claimKey)
    if (!row || (row.session_id ?? null) !== (request.caller_session ?? null)) {
      return { removedId: null, deletedDetached: false }
    }
    if (row.box_key && existingBoxKey && row.box_key !== existingBoxKey) {
      return { removedId: null, deletedDetached: false }
    }
    db.deleteWait(row.id)
    return { removedId: row.id, deletedDetached: row.state === "detached" }
  }

  function applyLocalWaitSideEffects(supersededId: string | null, clearedWaitId: string | null): void {
    if (clearedWaitId) {
      const local = waiters.find((w) => !w.settled && w.id === clearedWaitId)
      if (local) local.request = { ...local.request, claim_key: undefined }
    }
    if (supersededId) {
      const local = waiters.find((w) => !w.settled && w.id === supersededId)
      if (local) settleLocalWaiter(local, withdrawnResult("queue wait superseded by retry"))
    }
  }

  /**
   * Prune expired detached tickets before an external pick so a newcomer cannot
   * snipe a box that an already-attached waiter behind the expired hold owns.
   */
  function flushExpiredDetachedBeforePick(): void {
    if (draining || stopped) return
    const pruned = db.pruneExpiredDetachedWaits(now())
    if (pruned <= 0) return
    if (waiters.length > 0) {
      drainWaitQueue()
    } else {
      scheduleDetachedExpiry()
      emit()
    }
  }

  function pick(request: PickRequest): PickResult {
    if (!request.dry_run) flushExpiredDetachedBeforePick()
    const clockMs = now()
    const atMs = request.now_ms ?? clockMs
    const allowMutate = !request.dry_run

    const tx = db.withImmediateTransaction(() => {
      const existing = existingLiveClaimInTx(request)
      if (existing) {
        const cleaned = allowMutate
          ? removeSatisfiedClaimWaitInTx(request, existing.box)
          : { removedId: null, deletedDetached: false }
        return {
          result: existing,
          notify: cleaned.removedId !== null,
          supersededId: cleaned.removedId,
          clearedWaitId: null as string | null,
          detachedChanged: cleaned.deletedDetached,
          deletedDetached: cleaned.deletedDetached,
        }
      }

      const ticket = resolveWaitTicketInTx(request, atMs, allowMutate && request.now_ms === undefined)
      if (ticket.kind === "reject") {
        return {
          result: ticket.result,
          notify: false,
          supersededId: null as string | null,
          clearedWaitId: null as string | null,
          detachedChanged: false,
          deletedDetached: false,
        }
      }

      const selfWait = ticket.kind === "resume" ? ticket.row : null
      const effective =
        selfWait?.claim_key && !normalizeOptionalKey(request.claim_key)
          ? { ...request, claim_key: selfWait.claim_key }
          : request
      const outcome = pickInTx(effective, atMs, selfWait)
      if (!allowMutate) {
        return {
          result: outcome.result,
          notify: false,
          supersededId: null as string | null,
          clearedWaitId: null as string | null,
          detachedChanged: false,
          deletedDetached: false,
        }
      }

      let result = outcome.result
      let notify = outcome.claimed
      let supersededId: string | null = null
      let clearedWaitId: string | null = null
      let detachedChanged = false
      let deletedDetached = false

      if (result.ok) {
        if (selfWait) {
          db.deleteWait(selfWait.id)
          if (!result.existing_claim) db.recordWaitGrant(selfWait.size, selfWait.session_id, clockMs)
          result = {
            ...result,
            wait_id: selfWait.id,
            queued_wait_ms: Math.max(0, atMs - selfWait.enqueued_at_ms),
          }
          supersededId = selfWait.id
          detachedChanged = selfWait.state === "detached"
          deletedDetached = selfWait.state === "detached"
          notify = true
        } else if (ticket.kind === "replace_claim_key") {
          const replaced = releaseReplacedClaimKeyInTx(ticket.row, clockMs)
          clearedWaitId = replaced.clearedWaitId
          deletedDetached = replaced.deletedDetached
          detachedChanged = replaced.deletedDetached
          notify = true
        }
      } else if (result.unsatisfiable && selfWait && selfWait.state === "detached") {
        db.deleteWait(selfWait.id)
        detachedChanged = true
        deletedDetached = true
        notify = true
      }

      return { result, notify, supersededId, clearedWaitId, detachedChanged, deletedDetached }
    })

    // Never notify from inside BEGIN IMMEDIATE: subscribers read the database.
    applyLocalWaitSideEffects(tx.supersededId, tx.clearedWaitId)
    if (tx.detachedChanged) scheduleDetachedExpiry()
    if (tx.notify) emit()
    if (tx.deletedDetached && !stopped) drainWaitQueue()
    return tx.result
  }

  /* ---------------------------------------------------------------------- */
  /* Fair FIFO waiting queue                                                */
  /* ---------------------------------------------------------------------- */

  function scheduleDetachedExpiry(): void {
    if (detachedTimer !== null) {
      clearTimeout(detachedTimer)
      detachedTimer = null
    }
    if (stopped) return
    const nextMs = db.nextDetachedExpiryMs()
    if (nextMs === null) return
    const delay = Math.min(MAX_TIMER_DELAY_MS, Math.max(0, nextMs - now()))
    const timer = setTimeout(() => {
      detachedTimer = null
      if (stopped) return
      try {
        drainWaitQueue()
      } catch {
        // The database may have been closed directly without calling stop().
      }
    }, delay)
    ;(timer as { unref?: () => void }).unref?.()
    detachedTimer = timer
  }

  function recoverWaitQueue(): void {
    db.recoverOrphanedWaits(brokerId, now(), reconnectGraceMs)
    scheduleDetachedExpiry()
  }

  function fairOrderLocal(grants: ReadonlyMap<string, number>): WaitQueueWaiter[] {
    return [...waiters].sort((a, b) =>
      compareFairKey(
        { size: a.size, lastGrant: lastGrantFrom(grants, a.size, a.sessionId), seq: a.seq },
        { size: b.size, lastGrant: lastGrantFrom(grants, b.size, b.sessionId), seq: b.seq },
      ),
    )
  }

  function listWaitQueue(): readonly WaitQueueEntry[] {
    const atMs = now()
    const rows = db.listWaits()
    const items: Array<{
      id: string
      seq: number
      sessionId: string | null
      title: string
      kind: string | null
      size: BoxSize
      isLong: boolean
      mode: TaskMode
      enqueuedAtMs: number
      deadlineMs: number
      box: string | null
      claimKey: string | null
      blockedReason: string | null
      state: WaitState
      reconnectUntilMs: number | null
    }> = []
    const localIds = new Set<string>()
    for (const waiter of waiters) {
      if (waiter.settled) continue
      localIds.add(waiter.id)
      items.push({
        id: waiter.id,
        seq: waiter.seq,
        sessionId: waiter.sessionId,
        title: waiter.request.title ?? "",
        kind: waiter.request.kind ?? null,
        size: waiter.size,
        isLong: isLongTaskRequest(waiter.request),
        mode: waiter.request.mode ?? "exclusive",
        enqueuedAtMs: waiter.enqueuedAtMs,
        deadlineMs: waiter.deadlineMs,
        box: waiter.request.box ?? null,
        claimKey: normalizeOptionalKey(waiter.request.claim_key),
        blockedReason: waiter.lastReason,
        state: "attached",
        reconnectUntilMs: null,
      })
    }
    for (const row of rows) {
      if (localIds.has(row.id) || !isWaitRowLive(row, atMs)) continue
      items.push({
        id: row.id,
        seq: row.seq,
        sessionId: row.session_id,
        title: row.title,
        kind: row.kind,
        size: row.size,
        isLong: row.is_long === 1,
        mode: row.mode,
        enqueuedAtMs: row.enqueued_at_ms,
        deadlineMs: row.deadline_ms,
        box: row.box_key,
        claimKey: row.claim_key,
        blockedReason: row.state === "detached" ? DETACHED_BLOCKED_REASON : row.blocked_reason,
        state: row.state,
        reconnectUntilMs: row.state === "detached" ? row.reconnect_until_ms : null,
      })
    }
    if (items.length > 1) {
      const grants = db.getWaitGrantMap()
      items.sort((a, b) =>
        compareFairKey(
          { size: a.size, lastGrant: lastGrantFrom(grants, a.size, a.sessionId), seq: a.seq },
          { size: b.size, lastGrant: lastGrantFrom(grants, b.size, b.sessionId), seq: b.seq },
        ),
      )
    }
    return items.map((item, index) => ({
      id: item.id,
      position: index + 1,
      session_id: item.sessionId,
      session_title: item.sessionId ? (sessionTitleCache.get(item.sessionId) ?? null) : null,
      title: item.title,
      kind: item.kind,
      size: item.size,
      is_long: item.isLong,
      mode: item.mode,
      enqueued_at_ms: item.enqueuedAtMs,
      waited_ms: Math.max(0, atMs - item.enqueuedAtMs),
      deadline_ms: item.deadlineMs,
      box: item.box,
      claim_key: item.claimKey,
      blocked_reason: item.blockedReason,
      state: item.state,
      reconnect_until_ms: item.reconnectUntilMs,
    }))
  }

  /** Settle only the in-memory caller; callers own the matching SQLite transition. */
  function settleLocalWaiter(waiter: WaitQueueWaiter, result: PickResult): void {
    if (waiter.settled) return
    waiter.settled = true
    if (waiter.timer !== null) {
      clearTimeout(waiter.timer)
      waiter.timer = null
    }
    const index = waiters.indexOf(waiter)
    if (index >= 0) waiters.splice(index, 1)
    const detach = waiter.detach
    waiter.detach = null
    detach?.()
    recordSettledWait(waiter, result)
    waiter.resolve({ ...result, wait_id: waiter.id })
  }

  /**
   * Withdraw queued picks (attached or detached) by wait id, by claim_key, or
   * by owning session. A withdrawn waiter is removed from the queue at once and
   * any attached caller gets `ok: false`; nothing it never held is released.
   */
  function cancelWait(
    selector: { id?: string; claim_key?: string; session_id?: string },
    reason = "queue wait withdrawn",
  ): readonly WaitQueueEntry[] {
    const hasSelector = selector.id != null || selector.claim_key != null || selector.session_id != null
    if (!hasSelector) return []
    const listed = listWaitQueue()
    const deletedIds = new Set(db.deleteWaitsMatching(selector))
    const withdrawnIds = new Set<string>(deletedIds)
    for (const waiter of [...waiters]) {
      if (waiter.settled) continue
      const matches =
        deletedIds.has(waiter.id) ||
        ((selector.id == null || waiter.id === selector.id) &&
          (selector.claim_key == null || normalizeOptionalKey(waiter.request.claim_key) === selector.claim_key) &&
          (selector.session_id == null || waiter.sessionId === selector.session_id))
      if (!matches) continue
      withdrawnIds.add(waiter.id)
      settleLocalWaiter(waiter, withdrawnResult(reason))
    }
    const withdrawn = listed.filter((entry) => withdrawnIds.has(entry.id))
    if (withdrawn.length > 0 || deletedIds.size > 0) {
      scheduleDetachedExpiry()
      if (withdrawn.length > 0) emit()
      // A withdrawn large or detached waiter no longer holds boxes back.
      if (!stopped) drainWaitQueue()
    }
    return withdrawn
  }

  /** A session that ended withdraws its waiters and clears tool calls that cannot outlive it. */
  function handleSessionEvent(type: "deleted" | "interrupted" | "failed", sessionId: string): number {
    if (!sessionId) return 0
    const atMs = now()
    // Deleting a session cancels its background jobs too; an interrupted or
    // failed turn only stops foreground work, leaving detached jobs running.
    const includeBackground = type === "deleted"
    let touched = false
    for (const [callId, exec] of [...activeExecutes]) {
      if (exec.sessionId !== sessionId) continue
      if (!includeBackground && exec.jobId !== null) continue
      activeExecutes.delete(callId)
    }
    for (const entry of [...inFlightToolCalls.values()]) {
      if (entry.sessionId !== sessionId) continue
      if (!includeBackground) {
        if (entry.jobId !== null) continue
        if (entry.nested && entry.messageId && hasActiveExecuteForMessage(sessionId, entry.messageId, true)) {
          continue
        }
      }
      if (settleActiveToolCall(entry, true, atMs).length > 0) touched = true
    }
    if (touched) emit()
    return cancelWait({ session_id: sessionId }, "queue wait withdrawn: session " + type).length
  }

  /**
   * Expire overdue attached and detached tickets, then grant boxes to live
   * attached callers in fair order. Detached tickets are never granted here;
   * `pickInTx` holds a matching box for them until they reconnect or expire.
   * A waiter that cannot take the current capacity is skipped (no HOL blocking).
   */
  function drainWaitQueue(): void {
    if (stopped) return
    if (draining) {
      drainRequested = true
      return
    }
    for (;;) {
      draining = true
      drainRequested = false
      let changed = false
      try {
        const atMs = now()
        // Check local deadlines before pruning SQLite so expired callers always
        // report a timeout rather than a missing-row withdrawal.
        for (const waiter of [...waiters]) {
          if (waiter.settled) continue
          if (atMs >= waiter.deadlineMs) {
            db.deleteWaitIfOwned(waiter.id, brokerId)
            settleLocalWaiter(
              waiter,
              withdrawnResult("queue wait timed out after " + (atMs - waiter.enqueuedAtMs) + "ms"),
            )
            changed = true
          } else if (waiter.signal?.aborted) {
            db.deleteWaitIfOwned(waiter.id, brokerId, true)
            settleLocalWaiter(waiter, withdrawnResult("queue wait aborted"))
            changed = true
          }
        }
        if (db.pruneExpiredWaits(atMs) > 0) changed = true

        let granted = true
        while (granted && !stopped && waiters.length > 0) {
          granted = false
          const grants = db.getWaitGrantMap()
          for (const waiter of fairOrderLocal(grants)) {
            if (stopped) break
            if (waiter.settled) continue
            const stepNow = now()
            if (stepNow >= waiter.deadlineMs) {
              db.deleteWaitIfOwned(waiter.id, brokerId)
              settleLocalWaiter(
                waiter,
                withdrawnResult("queue wait timed out after " + (stepNow - waiter.enqueuedAtMs) + "ms"),
              )
              changed = true
              continue
            }
            if (waiter.signal?.aborted) {
              db.deleteWaitIfOwned(waiter.id, brokerId, true)
              settleLocalWaiter(waiter, withdrawnResult("queue wait aborted"))
              changed = true
              continue
            }

            type StepOutcome =
              | { kind: "gone" }
              | { kind: "lost_ownership"; retryUntil: number | null }
              | { kind: "blocked"; reason: string }
              | { kind: "granted"; result: PickResult }

            let step: StepOutcome
            try {
              step = db.withImmediateTransaction<StepOutcome>(() => {
                const row = db.getWait(waiter.id)
                if (!row) return { kind: "gone" }
                if (row.state !== "attached" || row.owner_broker !== brokerId) {
                  const retryUntil =
                    row.state === "detached" && isWaitRowLive(row, stepNow)
                      ? (row.reconnect_until_ms ?? row.deadline_ms)
                      : null
                  return { kind: "lost_ownership", retryUntil }
                }
                const outcome = pickInTx(waiter.request, waiter.request.now_ms ?? stepNow, row)
                if (!outcome.result.ok) {
                  if (row.blocked_reason !== outcome.result.reason) {
                    db.setWaitBlockedReason(row.id, outcome.result.reason, stepNow)
                  }
                  return { kind: "blocked", reason: outcome.result.reason }
                }
                db.deleteWait(row.id)
                if (!outcome.result.existing_claim) {
                  db.recordWaitGrant(row.size, row.session_id, stepNow)
                }
                return { kind: "granted", result: outcome.result }
              })
            } catch (error) {
              // One waiter's failed pick must never stall the waiters behind it.
              waiter.lastReason = "pick failed: " + errorMessage(error)
              continue
            }

            if (step.kind === "gone") {
              settleLocalWaiter(waiter, withdrawnResult("queue wait withdrawn"))
              changed = true
              continue
            }
            if (step.kind === "lost_ownership") {
              settleLocalWaiter(waiter, stoppedResult(step.retryUntil))
              changed = true
              continue
            }
            if (step.kind === "blocked") {
              waiter.lastReason = step.reason
              continue
            }
            settleLocalWaiter(waiter, {
              ...step.result,
              queued_wait_ms: Math.max(0, now() - waiter.enqueuedAtMs),
            })
            changed = true
            granted = true
            break
          }
        }
        if (!stopped) scheduleDetachedExpiry()
      } finally {
        draining = false
      }
      if (changed && !stopped) emit()
      if (!drainRequested || stopped) break
    }
  }

  /**
   * Pick now, or wait in the durable fair queue. Immediate placement and
   * ticket creation/re-attachment happen in one `BEGIN IMMEDIATE` transaction.
   */
  function pickOrWait(
    request: PickRequest,
    options: { signal?: AbortSignal; onEnqueue?: (waitId: string) => void } = {},
  ): Promise<PickResult> {
    // A caller that already went away must not be handed a lease it cannot use.
    if (options.signal?.aborted) return Promise.resolve(withdrawnResult("queue wait aborted"))
    if (stopped) return Promise.resolve(stoppedResult(null))
    if (request.dry_run) return Promise.resolve(pick(request))

    const waitMs = Math.min(
      MAX_QUEUE_WAIT_MS,
      Math.max(0, Math.floor(request.queue_wait_ms ?? (request.queue ? DEFAULT_QUEUE_WAIT_MS : 0))),
    )
    if (waitMs <= 0) return Promise.resolve(pick(request))

    flushExpiredDetachedBeforePick()
    const atMs = now()
    const rankAtMs = request.now_ms ?? atMs

    type EnqueueTx =
      | {
          kind: "done"
          result: PickResult
          notify: boolean
          supersededId: string | null
          clearedWaitId: string | null
          detachedChanged: boolean
          deletedDetached: boolean
        }
      | {
          kind: "queued"
          row: WaitRow
          effective: PickRequest
          supersededId: string | null
          clearedWaitId: string | null
          detachedChanged: boolean
          deletedDetached: boolean
        }

    const tx = db.withImmediateTransaction<EnqueueTx>(() => {
      const prunedDetached = db.pruneExpiredDetachedWaits(atMs) > 0
      const existing = existingLiveClaimInTx(request)
      if (existing) {
        const cleaned = removeSatisfiedClaimWaitInTx(request, existing.box)
        return {
          kind: "done",
          result: existing,
          notify: cleaned.removedId !== null || prunedDetached,
          supersededId: cleaned.removedId,
          clearedWaitId: null,
          detachedChanged: cleaned.deletedDetached || prunedDetached,
          deletedDetached: cleaned.deletedDetached || prunedDetached,
        }
      }

      const ticket = resolveWaitTicketInTx(request, atMs, true)
      if (ticket.kind === "reject") {
        return {
          kind: "done",
          result: ticket.result,
          notify: prunedDetached,
          supersededId: null,
          clearedWaitId: null,
          detachedChanged: prunedDetached,
          deletedDetached: prunedDetached,
        }
      }

      const selfWait = ticket.kind === "resume" ? ticket.row : null
      const effective =
        selfWait?.claim_key && !normalizeOptionalKey(request.claim_key)
          ? { ...request, claim_key: selfWait.claim_key }
          : request
      const outcome = pickInTx(effective, rankAtMs, selfWait)

      if (outcome.result.ok) {
        if (selfWait) {
          db.deleteWait(selfWait.id)
          if (!outcome.result.existing_claim) db.recordWaitGrant(selfWait.size, selfWait.session_id, atMs)
          return {
            kind: "done",
            result: {
              ...outcome.result,
              wait_id: selfWait.id,
              queued_wait_ms: Math.max(0, atMs - selfWait.enqueued_at_ms),
            },
            notify: true,
            supersededId: selfWait.id,
            clearedWaitId: null,
            detachedChanged: selfWait.state === "detached" || prunedDetached,
            deletedDetached: selfWait.state === "detached" || prunedDetached,
          }
        }
        const replaced =
          ticket.kind === "replace_claim_key"
            ? releaseReplacedClaimKeyInTx(ticket.row, atMs)
            : { deletedDetached: false, clearedWaitId: null }
        return {
          kind: "done",
          result: outcome.result,
          notify: outcome.claimed || replaced.deletedDetached || replaced.clearedWaitId !== null || prunedDetached,
          supersededId: null,
          clearedWaitId: replaced.clearedWaitId,
          detachedChanged: replaced.deletedDetached || prunedDetached,
          deletedDetached: replaced.deletedDetached || prunedDetached,
        }
      }

      // An unsatisfiable pinned request can never be granted by waiting: never
      // enqueue it (it would hold a queue slot until its deadline for nothing).
      if (outcome.result.unsatisfiable) {
        let removedDetached = false
        if (selfWait && selfWait.state === "detached") {
          db.deleteWait(selfWait.id)
          removedDetached = true
        }
        return {
          kind: "done",
          result: outcome.result,
          notify: removedDetached || prunedDetached,
          supersededId: null,
          clearedWaitId: null,
          detachedChanged: removedDetached || prunedDetached,
          deletedDetached: removedDetached || prunedDetached,
        }
      }

      if (selfWait) {
        // Never extend a resumed ticket past its original deadline; a shorter
        // retry waitMs caps how long this call waits.
        const deadlineMs = Math.min(selfWait.deadline_ms, atMs + waitMs)
        const row = db.attachWait({
          id: selfWait.id,
          ownerBroker: brokerId,
          deadlineMs,
          title: effective.title ?? "",
          kind: effective.kind ?? null,
          requestJson: serializeWaitRequest(effective),
          blockedReason: outcome.result.reason,
          nowMs: atMs,
        })
        if (!row) {
          return {
            kind: "done",
            result: withdrawnResult("queue wait " + selfWait.id + " is no longer active", selfWait.id),
            notify: prunedDetached,
            supersededId: null,
            clearedWaitId: null,
            detachedChanged: prunedDetached,
            deletedDetached: prunedDetached,
          }
        }
        return {
          kind: "queued",
          row,
          effective,
          supersededId: selfWait.id,
          clearedWaitId: null,
          detachedChanged: selfWait.state === "detached" || prunedDetached,
          deletedDetached: prunedDetached,
        }
      }

      const replaced =
        ticket.kind === "replace_claim_key"
          ? releaseReplacedClaimKeyInTx(ticket.row, atMs)
          : { deletedDetached: false, clearedWaitId: null }
      const row = db.insertWait({
        id: nextId("wait"),
        claimKey: normalizeOptionalKey(effective.claim_key),
        sessionId: effective.caller_session ?? null,
        size: resolveRequestSize(effective),
        mode: effective.mode ?? "exclusive",
        isLong: isLongTaskRequest(effective),
        boxKey: effective.box ?? null,
        title: effective.title ?? "",
        kind: effective.kind ?? null,
        requestJson: serializeWaitRequest(effective),
        enqueuedAtMs: atMs,
        deadlineMs: atMs + waitMs,
        ownerBroker: brokerId,
        blockedReason: outcome.result.reason,
      })
      return {
        kind: "queued",
        row,
        effective,
        supersededId: null,
        clearedWaitId: replaced.clearedWaitId,
        detachedChanged: replaced.deletedDetached || prunedDetached,
        deletedDetached: replaced.deletedDetached || prunedDetached,
      }
    })

    applyLocalWaitSideEffects(tx.supersededId, tx.clearedWaitId)

    if (tx.kind === "done") {
      if (tx.detachedChanged) scheduleDetachedExpiry()
      if (tx.notify) emit()
      if (tx.deletedDetached && !stopped) drainWaitQueue()
      return Promise.resolve(tx.result)
    }

    const row = tx.row
    const signal = options.signal
    const waited = new Promise<PickResult>((resolve) => {
      const waiter: WaitQueueWaiter = {
        id: row.id,
        seq: row.seq,
        request: tx.effective,
        size: row.size,
        sessionId: row.session_id,
        enqueuedAtMs: row.enqueued_at_ms,
        deadlineMs: row.deadline_ms,
        signal,
        timer: null,
        settled: false,
        resolve,
        lastReason: row.blocked_reason,
        detach: null,
      }
      waiters.push(waiter)

      // The timer is only a hint: drainWaitQueue() also checks the virtual clock
      // so tests with a fake now() stay deterministic with no real timer firing.
      const delay = Math.min(MAX_TIMER_DELAY_MS, Math.max(0, row.deadline_ms - atMs))
      const timer = setTimeout(() => {
        if (stopped) return
        try {
          drainWaitQueue()
        } catch {
          // The database may have been closed directly without calling stop().
        }
      }, delay)
      ;(timer as { unref?: () => void }).unref?.()
      waiter.timer = timer

      // The waiter lives exactly as long as its caller: an aborted tool call
      // (cancelled Code Mode job, stopped agent, dropped RPC) leaves the queue.
      if (signal) {
        const abort = (): void => {
          if (waiter.settled) return
          try {
            db.deleteWaitIfOwned(waiter.id, brokerId, true)
          } catch {
            // The database may have been closed directly; still settle the caller.
          }
          settleLocalWaiter(waiter, withdrawnResult("queue wait aborted"))
          emit()
          if (!stopped) {
            try {
              drainWaitQueue()
            } catch {
              // Ignore closed database on teardown.
            }
          }
        }
        signal.addEventListener("abort", abort, { once: true })
        waiter.detach = () => signal.removeEventListener("abort", abort)
      }

      if (tx.detachedChanged) scheduleDetachedExpiry()

      try {
        options.onEnqueue?.(waiter.id)
      } catch {
        // An observer must never break the wait.
      }

      if (tx.deletedDetached && !stopped) drainWaitQueue()
    })
    if (!signal) return waited
    return waited.then((result) => {
      // Granted, but the caller went away before it could see the lease: hand
      // the box straight back rather than orphaning it until the grace ends.
      if (!signal.aborted || !result.ok || !result.task || result.existing_claim) return result
      release(result.task.id, { status: "cancelled", error: "queue wait aborted after grant" })
      return withdrawnResult("queue wait aborted", result.wait_id)
    })
  }

  /* ---------------------------------------------------------------------- */
  /* Leases & shell lifecycle                                               */
  /* ---------------------------------------------------------------------- */

  function kickRepos(boxKey: string): void {
    if (stopped) return
    void refreshRepos(boxKey).catch(() => {
      // A failed post-exit scan is recorded on the next regular refresh.
    })
  }

  function release(
    taskId: string,
    opts: { status?: "done" | "failed" | "cancelled"; error?: string | null } = {},
  ): TaskRow | null {
    const atMs = now()
    // Releasing a manual pick while a tracked shell is still running is not
    // trailing idle time; recordActivity is a no-op on already-terminal tasks.
    if (hasTrackedWork(taskId)) db.recordActivity(taskId, atMs)
    const task = db.releaseTask(taskId, { ...opts, nowMs: atMs })
    if (!task) return null
    // Rule 6: every lease end flags the box and sweeps the task's slice,
    // containers and proxy socket — a clean exit gets no exception. The flag is
    // set synchronously before this returns; the kill script runs in parallel
    // and clears it once the box is safe to pick again.
    const box = db.getBoxById(task.box_id)
    if (box && !isMasterBox(box)) {
      db.markBoxNeedsClean(box.id, "release cleanup " + task.id, atMs)
      void startCleanup(box, task.id)
    }
    // A released lease no longer tracks shells: a late exit must never revive
    // it. A still-running shell goes back to the unattached pool so that, if
    // the same session picks this box again while it lives, reapTasks() can
    // adopt it as live work (docs/leases.md).
    for (const [shellId, entry] of [...runningShells]) {
      if (entry.taskId !== taskId) continue
      runningShells.delete(shellId)
      if (entry.sessionId === null) continue
      unattachedShells.set(shellId, {
        id: entry.id,
        boxKey: entry.boxKey,
        sessionId: entry.sessionId,
        startedAtMs: entry.startedAtMs,
      })
      if (unattachedShells.size > 500) {
        const oldest = unattachedShells.keys().next().value
        if (oldest) unattachedShells.delete(oldest)
      }
    }
    detachToolActivityForTask(taskId)
    drainWaitQueue()
    emit()
    kickRepos(task.box_key)
    return task
  }

  /** Machine prefix of a shell's output file, else its cwd; "local" shells are never leased. */
  function shellBoxKey(info: ShellEventInfo): string | undefined {
    const key = parseBoxKey(info.file) ?? parseBoxKey(info.cwd)
    if (!key || key === "local") return undefined
    return key
  }

  /** Remember a started shell under the manual task whose session owns it. */
  function attachRunningShell(
    taskId: string,
    shellId: string,
    boxKey: string,
    sessionId: string | null,
    startedAtMs: number,
    adopted = false,
  ): void {
    // The task may have been released while a lineage lookup was in flight.
    const task = db.getTask(taskId)
    if (!task || (task.status !== "claimed" && task.status !== "running")) return
    unattachedShells.delete(shellId)
    runningShells.set(shellId, { id: shellId, boxKey, sessionId, taskId, startedAtMs, adopted })
    db.recordShellStart(taskId, startedAtMs)
    emit()
  }

  /**
   * Wrap a plain shell command in the active manual lease's task scope when
   * `sessionId` (or a session it descends from) owns that lease on `boxKey`.
   *
   * Only Linux boxes can scope a command (systemd user slice + Docker proxy);
   * elsewhere, and when nothing matches or the command is already tagged, the
   * command is returned untouched.
   */
  async function wrapShellCommandForSession(
    boxKey: string,
    sessionId: string | undefined,
    command: string,
  ): Promise<string> {
    if (typeof command !== "string" || command.length === 0) return command
    if (command.includes("OPENCODE_TASK_ID=")) return command
    const box = db.getBox(boxKey)
    if (!box || isMasterBox(box)) return command
    if ((box.os ?? "").toLowerCase() !== "linux") return command

    const tasks = db
      .listTasks({ boxKey, activeOnly: true })
      .filter((task) => task.shell_id === null)
    let match: TaskRow | null = null
    // The common case is the picking session itself; only then walk lineage.
    for (const task of tasks) {
      if (sessionId && task.owner_session === sessionId) {
        match = task
        break
      }
    }
    if (!match) {
      for (const task of tasks) {
        if (await isSessionOwnedBy(sessionId, task.owner_session)) {
          match = task
          break
        }
      }
    }
    if (!match) return command
    return wrapCommandInTaskScope(match.id, command, { dockerProxy: true, os: box.os })
  }

  function rememberBounded(set: Set<string>, value: string, max: number): void {
    set.delete(value)
    set.add(value)
    while (set.size > max) {
      const oldest = set.values().next().value
      if (oldest === undefined) break
      set.delete(oldest)
    }
  }

  function uniqueWorkerBoxKeys(boxKeys: readonly string[] | undefined): string[] {
    if (!Array.isArray(boxKeys)) return []
    const seen = new Set<string>()
    for (const raw of boxKeys) {
      if (typeof raw !== "string") continue
      const key = raw.trim()
      if (!key || key === "local") continue
      seen.add(key)
    }
    return [...seen]
  }

  function isLiveManualTask(task: TaskRow | null): task is TaskRow {
    return task !== null && task.shell_id === null && (task.status === "claimed" || task.status === "running")
  }

  /** Refresh a live manual (`boxes.pick`) lease without altering shell exit state or terminal rows. */
  function touchManualTask(taskId: string, atMs: number): boolean {
    if (!isLiveManualTask(db.getTask(taskId))) return false
    return db.recordActivity(taskId, atMs)
  }

  /** Drop a finished task from in-flight tool calls so late completions never revive or retarget it. */
  function detachToolActivityForTask(taskId: string): void {
    for (const [callId, entry] of [...inFlightToolCalls]) {
      const had = entry.taskIds.delete(taskId)
      if (entry.resolving) entry.releasedTaskIds.add(taskId)
      if (had && !entry.resolving && entry.taskIds.size === 0) {
        entry.ended = true
        entry.refreshOnEnd = false
        inFlightToolCalls.delete(callId)
        rememberBounded(recentEndedToolCalls, callId, MAX_RECENT_TOOL_CALLS)
      }
    }
  }

  function settleActiveToolCall(entry: ActiveToolCall, refresh: boolean, atMs: number): string[] {
    if (entry.ended) return []
    entry.ended = true
    entry.endedAtMs = atMs
    entry.refreshOnEnd = refresh
    inFlightToolCalls.delete(entry.callId)
    rememberBounded(recentEndedToolCalls, entry.callId, MAX_RECENT_TOOL_CALLS)
    if (!refresh) return []
    const touched: string[] = []
    for (const taskId of entry.taskIds) {
      if (entry.releasedTaskIds.has(taskId)) continue
      if (touchManualTask(taskId, atMs)) touched.push(taskId)
    }
    return touched
  }

  function hasActiveExecuteForMessage(sessionId: string, messageId: string, backgroundOnly = false): boolean {
    for (const exec of activeExecutes.values()) {
      if (exec.sessionId !== sessionId || exec.messageId !== messageId) continue
      if (!backgroundOnly || exec.jobId !== null) return true
    }
    return false
  }

  function settleOrphanedNestedCalls(sessionId: string, messageId: string, atMs: number): boolean {
    if (hasActiveExecuteForMessage(sessionId, messageId)) return false
    let touched = false
    for (const entry of [...inFlightToolCalls.values()]) {
      if (!entry.nested || entry.sessionId !== sessionId || entry.messageId !== messageId) continue
      if (settleActiveToolCall(entry, true, atMs).length > 0) touched = true
    }
    return touched
  }

  async function hasInFlightToolActivity(task: TaskRow): Promise<boolean> {
    for (const entry of inFlightToolCalls.values()) {
      if (!entry.ended && entry.taskIds.has(task.id)) return true
    }
    // Wait for any in-flight lineage lookup on this box so a descendant call
    // cannot lose the lease in the gap before its parent chain resolves.
    const pending: Promise<void>[] = []
    for (const entry of inFlightToolCalls.values()) {
      if (
        !entry.ended &&
        entry.resolving &&
        entry.pending &&
        entry.boxKeys.has(task.box_key) &&
        !entry.releasedTaskIds.has(task.id)
      ) {
        pending.push(entry.pending)
      }
    }
    if (pending.length === 0) return false
    await Promise.allSettled(pending)
    for (const entry of inFlightToolCalls.values()) {
      if (!entry.ended && entry.taskIds.has(task.id)) return true
    }
    return false
  }

  async function beginToolActivity(info: ToolActivityInfo): Promise<readonly string[]> {
    const sessionId = typeof info?.sessionId === "string" && info.sessionId.length > 0 ? info.sessionId : undefined
    if (!sessionId) return []
    const callId = typeof info.callId === "string" && info.callId.length > 0 ? info.callId : undefined
    if (callId && (recentEndedToolCalls.has(callId) || inFlightToolCalls.has(callId))) return []

    const boxKeys = uniqueWorkerBoxKeys(info.boxKeys)
    if (boxKeys.length === 0) return []

    const startedAtMs = now()
    const directTasks: TaskRow[] = []
    const lineageTasks: TaskRow[] = []
    for (const boxKey of boxKeys) {
      const box = db.getBox(boxKey)
      if (!box || isMasterBox(box)) continue
      for (const task of db.listTasks({ boxKey, activeOnly: true })) {
        if (task.shell_id !== null || !task.owner_session) continue
        if (task.owner_session === sessionId) directTasks.push(task)
        else lineageTasks.push(task)
      }
    }
    if (directTasks.length === 0 && lineageTasks.length === 0) {
      if (callId) rememberBounded(recentEndedToolCalls, callId, MAX_RECENT_TOOL_CALLS)
      return []
    }

    // Without a call id there is no end hook to pair with: refresh once only.
    if (!callId) {
      const touched: string[] = []
      for (const task of directTasks) {
        if (touchManualTask(task.id, startedAtMs)) touched.push(task.id)
      }
      for (const task of lineageTasks) {
        if (!(await isSessionOwnedBy(sessionId, task.owner_session))) continue
        if (stopped) break
        if (touchManualTask(task.id, now())) touched.push(task.id)
      }
      if (touched.length > 0) emit()
      return touched
    }

    const entry: ActiveToolCall = {
      callId,
      sessionId,
      messageId: typeof info.messageId === "string" && info.messageId.length > 0 ? info.messageId : null,
      nested: info.nested === true,
      boxKeys: new Set(boxKeys),
      taskIds: new Set<string>(),
      releasedTaskIds: new Set<string>(),
      startedAtMs,
      jobId: null,
      resolving: lineageTasks.length > 0,
      pending: null,
      ended: false,
      endedAtMs: null,
      refreshOnEnd: true,
    }

    const matched: string[] = []
    let anyTouched = false
    for (const task of directTasks) {
      entry.taskIds.add(task.id)
      matched.push(task.id)
      if (touchManualTask(task.id, startedAtMs)) anyTouched = true
    }

    // Insert before awaiting lineage so an overlapping end/release/reap sees it.
    inFlightToolCalls.set(callId, entry)
    while (inFlightToolCalls.size > MAX_IN_FLIGHT_TOOL_CALLS) {
      const oldest = inFlightToolCalls.values().next().value
      if (!oldest) break
      settleActiveToolCall(oldest, false, startedAtMs)
    }
    if (anyTouched) emit()

    if (lineageTasks.length === 0) return matched

    const resolveLineage = async (): Promise<void> => {
      let lineageTouched = false
      try {
        for (const task of lineageTasks) {
          const owned = await isSessionOwnedBy(sessionId, task.owner_session)
          if (!owned || stopped || entry.releasedTaskIds.has(task.id)) continue
          if (entry.ended) {
            if (entry.refreshOnEnd && touchManualTask(task.id, entry.endedAtMs ?? startedAtMs)) {
              matched.push(task.id)
              lineageTouched = true
            }
            continue
          }
          if (!isLiveManualTask(db.getTask(task.id))) continue
          entry.taskIds.add(task.id)
          matched.push(task.id)
          if (touchManualTask(task.id, now())) lineageTouched = true
        }
      } finally {
        entry.resolving = false
        entry.pending = null
        if (!entry.ended && entry.taskIds.size === 0) {
          inFlightToolCalls.delete(callId)
          rememberBounded(recentEndedToolCalls, callId, MAX_RECENT_TOOL_CALLS)
        }
      }
      if (lineageTouched) emit()
    }

    entry.pending = resolveLineage()
    await entry.pending
    return matched
  }

  async function endToolActivity(info: ToolActivityEndInfo): Promise<readonly string[]> {
    const callId = typeof info?.callId === "string" && info.callId.length > 0 ? info.callId : undefined
    const refresh = info?.refresh !== false
    const atMs = now()

    if (callId) {
      const entry = inFlightToolCalls.get(callId)
      if (entry) {
        const touched = settleActiveToolCall(entry, refresh, atMs)
        if (touched.length > 0) emit()
        return touched
      }
      if (recentEndedToolCalls.has(callId)) return []
      rememberBounded(recentEndedToolCalls, callId, MAX_RECENT_TOOL_CALLS)
    }

    if (!refresh) return []
    const sessionId = typeof info?.sessionId === "string" && info.sessionId.length > 0 ? info.sessionId : undefined
    if (!sessionId) return []
    const boxKeys = uniqueWorkerBoxKeys(info?.boxKeys)
    if (boxKeys.length === 0) return []

    // Unseen call id (for example, after a plugin reload or broker restart):
    // refresh currently live manual leases owned by the caller or an ancestor.
    const touched: string[] = []
    for (const boxKey of boxKeys) {
      const box = db.getBox(boxKey)
      if (!box || isMasterBox(box)) continue
      for (const task of db.listTasks({ boxKey, activeOnly: true })) {
        if (task.shell_id !== null || !task.owner_session) continue
        if (task.owner_session !== sessionId && !(await isSessionOwnedBy(sessionId, task.owner_session))) continue
        if (stopped) return touched
        if (touchManualTask(task.id, atMs)) touched.push(task.id)
      }
    }
    if (touched.length > 0) emit()
    return touched
  }

  function beginExecuteCall(info: { callId: string; sessionId: string; messageId: string }): void {
    if (!info?.callId || !info.sessionId || !info.messageId) return
    if (activeExecutes.has(info.callId)) return
    activeExecutes.set(info.callId, {
      callId: info.callId,
      sessionId: info.sessionId,
      messageId: info.messageId,
      jobId: null,
    })
    while (activeExecutes.size > MAX_ACTIVE_EXECUTES) {
      const oldest = activeExecutes.keys().next().value
      if (oldest === undefined) break
      activeExecutes.delete(oldest)
    }
  }

  function handleToolEvent(type: "success" | "failed", info: { callId: string; jobId?: string }): void {
    const callId = typeof info?.callId === "string" && info.callId.length > 0 ? info.callId : undefined
    if (!callId) return
    const jobId = typeof info.jobId === "string" && info.jobId.length > 0 ? info.jobId : undefined
    const atMs = now()
    let touched = false

    const entry = inFlightToolCalls.get(callId)
    if (entry) {
      if (type === "success" && jobId && !recentEndedJobs.has(jobId)) {
        entry.jobId = jobId
      } else if (settleActiveToolCall(entry, true, atMs).length > 0) {
        touched = true
      }
    }

    const exec = activeExecutes.get(callId)
    if (exec) {
      if (type === "success" && jobId && !recentEndedJobs.has(jobId)) {
        exec.jobId = jobId
      } else {
        activeExecutes.delete(callId)
        if (settleOrphanedNestedCalls(exec.sessionId, exec.messageId, atMs)) touched = true
      }
    }

    if (touched) emit()
  }

  function handleJobEvent(info: { jobId: string; status: "running" | "completed" | "error" | "cancelled" }): void {
    const jobId = typeof info?.jobId === "string" && info.jobId.length > 0 ? info.jobId : undefined
    if (!jobId || info.status === "running") return
    rememberBounded(recentEndedJobs, jobId, MAX_RECENT_ENDED_JOBS)
    const atMs = now()
    let touched = false

    for (const entry of [...inFlightToolCalls.values()]) {
      if (entry.jobId !== jobId) continue
      if (settleActiveToolCall(entry, true, atMs).length > 0) touched = true
    }
    for (const [callId, exec] of [...activeExecutes]) {
      if (exec.jobId !== jobId) continue
      activeExecutes.delete(callId)
      if (settleOrphanedNestedCalls(exec.sessionId, exec.messageId, atMs)) touched = true
    }
    if (touched) emit()
  }

  /**
   * A host shell event. There are no heartbeats: a shell's lifetime *is* the
   * lease. `created` attaches the shell to a manual claim owned by the same
   * session or one of its descendants; `exited`/`deleted` releases a
   * `boxes.run` lease immediately and starts the grace window for a manual one.
   */
  function handleShellEvent(type: "created" | "exited" | "deleted", info: ShellEventInfo): void {
    if (type === "created") {
      if (!info.id || !info.sessionID) return
      const boxKey = shellBoxKey(info)
      if (!boxKey) return
      const shellId = info.id
      const sessionID = info.sessionID
      const startedAtMs = now()
      if (runningShells.has(shellId)) return

      const tasks = db
        .listTasks({ boxKey, activeOnly: true })
        .filter((task) => task.shell_id === null)
      // The session that picked the lease, or a descendant (subagent) session.
      const direct = tasks.find((task) => task.owner_session === sessionID)
      if (direct) {
        attachRunningShell(direct.id, shellId, boxKey, sessionID, startedAtMs)
        return
      }

      unattachedShells.set(shellId, { id: shellId, boxKey, sessionId: sessionID, startedAtMs })
      if (unattachedShells.size > 500) {
        const oldest = unattachedShells.keys().next().value
        if (oldest) unattachedShells.delete(oldest)
      }
      for (const task of tasks) {
        void (async () => {
          if (!(await isSessionOwnedBy(sessionID, task.owner_session))) return
          if (runningShells.has(shellId)) return
          // The shell may have exited while the lineage lookup was in flight.
          const exit = recentExits.get(shellId)
          if (exit) {
            db.recordShellStart(task.id, startedAtMs)
            db.recordShellExit(task.id, exit.exitCode, exit.atMs)
            emit()
            return
          }
          attachRunningShell(task.id, shellId, boxKey, sessionID, startedAtMs)
        })().catch(() => {
          // A lineage failure just leaves the shell unattached.
        })
      }
      return
    }

    if (!info.id) return
    unattachedShells.delete(info.id)
    const atMs = now()
    const exitCode = typeof info.exitCode === "number" ? info.exitCode : null
    const okExit =
      type === "exited" && exitCode === 0 && info.status !== "timeout" && info.status !== "killed"

    // Single-shell boxes.run leases release the moment their shell is gone.
    const released = db.releaseTasksByShell(info.id, okExit ? "done" : "failed", atMs)
    for (const task of released) {
      detachToolActivityForTask(task.id)
      kickRepos(task.box_key)
      // Rule 6 also covers a bound shell that exits on its own: flag the box
      // and sweep whatever the run daemonized before the next pick can see it.
      const box = db.getBoxById(task.box_id)
      if (box && !isMasterBox(box)) {
        db.markBoxNeedsClean(box.id, "shell exit cleanup " + task.id, atMs)
        void startCleanup(box, task.id)
      }
    }
    if (released.length > 0) emit()

    // A tracked manual pick keeps its lease and starts the grace window instead.
    const tracked = runningShells.get(info.id)
    if (tracked) {
      runningShells.delete(info.id)
      db.recordShellExit(tracked.taskId, okExit ? 0 : (exitCode ?? 1), atMs)
      emit()
    }

    rememberExit(info.id, okExit ? 0 : (exitCode ?? 1), atMs)
  }

  /* ---------------------------------------------------------------------- */
  /* Run & smart reaper                                                     */
  /* ---------------------------------------------------------------------- */

  /** A box is online when its last Tier A probe is fresh and it is schedulable. */
  function isOnline(box: BoxRow, atMs: number): boolean {
    if (box.state === "disabled" || box.state === "retired") return false
    if (box.last_seen_ms == null) return false
    return atMs - box.last_seen_ms <= STALE_AFTER_MS
  }

  /** Working directory for a run: explicit, else a reusable checkout, else home. */
  function selectWorkdir(selected: RankedBox, request: RunRequest): string {
    if (request.workdir && request.workdir.trim().length > 0) return request.workdir
    for (const match of selected.repo_matches) {
      if (!match.needs_worktree && match.checkout_path) return match.checkout_path
    }
    return "~"
  }

  function failedRun(
    reason: string,
    fields: Pick<
      RunResult,
      | "box"
      | "task_id"
      | "shell_id"
      | "workdir"
      | "status"
      | "exited"
      | "lease_released"
      | "selected"
      | "unsatisfiable"
      | "wait_id"
      | "retryable"
      | "retry_until_ms"
    >,
  ): RunResult {
    return {
      ok: false,
      ...fields,
      exit_code: null,
      output_tail: null,
      reason,
    }
  }

  /** Last RUN_OUTPUT_TAIL_BYTES of a shell's output, or null when unavailable. */
  async function readOutputTail(shellId: string): Promise<string | null> {
    if (typeof transport.readShellOutput !== "function") return null
    try {
      const probe = await transport.readShellOutput(shellId, { cursor: 0, limit: 1 })
      const start = Math.max(0, probe.size - RUN_OUTPUT_TAIL_BYTES)
      const page = await transport.readShellOutput(shellId, { cursor: start })
      return start > 0 ? page.output : page.output.slice(-RUN_OUTPUT_TAIL_BYTES)
    } catch {
      return null
    }
  }

  /**
   * Kill whatever an expired task left behind and clear the box's cleanup flag.
   * A failed sweep leaves `needs_clean` set so the next reaper tick retries and
   * the ranker keeps refusing the box.
   */
  async function cleanExpiredBox(box: BoxRow, taskId?: string): Promise<boolean> {
    if (isMasterBox(box)) return false
    // With no active lease left on the box, nothing on it belongs to a task:
    // the sweep may also reclaim unlabelled legacy containers (opencode.keep
    // is still exempt).
    const sweepUnlabelled = db.getActiveTaskIds(box.id).size === 0
    try {
      if (taskId) {
        await transport.runOnBox(box, buildCgroupCleanupScript(taskId, { sweepUnlabelled }), { timeoutMs: 10_000 })
      } else {
        // No specific task: the box still owns live work, so leave the flag.
        if (db.getActiveTaskIds(box.id).size > 0) return false
        // Otherwise sweep the most recent expired tasks' process trees. The
        // kill script is a no-op for ids whose processes already exited.
        const expired = db
          .listTasks({ boxKey: box.key, limit: 20 })
          .filter((task) => task.status === "expired")
        if (expired.length === 0 && (box.os ?? "").toLowerCase() === "linux") {
          // An idle Linux worker owes a full safety sweep, not a task kill.
          await transport.runOnBox(box, buildIdleBoxSweepScript(), { timeoutMs: 10_000 })
        }
        for (const task of expired) {
          await transport.runOnBox(box, buildCgroupCleanupScript(task.id, { sweepUnlabelled }), { timeoutMs: 10_000 })
        }
      }
      db.clearBoxNeedsClean(box.id, now())
      drainWaitQueue()
      emit()
      return true
    } catch {
      // A transient transport failure must not clear the flag.
      return false
    }
  }

  /** Dedupe key for one task's cleanup on one box. */
  function cleanKey(boxKey: string, taskId: string): string {
    return boxKey + ":" + taskId
  }

  /**
   * Start the cleanup a finished lease owes, reusing the in-flight promise so
   * release, shell exit, reaper and RPC callers never run the kill script twice.
   * A failed sweep leaves `needs_clean = 1` for the reaper to retry.
   */
  function startCleanup(box: BoxRow, taskId: string): Promise<boolean> {
    if (isMasterBox(box)) return Promise.resolve(false)
    const key = cleanKey(box.key, taskId)
    const running = cleanInFlight.get(key)
    if (running) return running
    const promise = cleanExpiredBox(box, taskId).finally(() => {
      if (cleanInFlight.get(key) === promise) cleanInFlight.delete(key)
    })
    cleanInFlight.set(key, promise)
    return promise
  }

  /**
   * Await the cleanup `release()` already started (and retry once if it
   * failed) so a short `boxes.run` returns only after the box is clean.
   */
  async function waitForClean(boxKey: string, taskId: string): Promise<boolean> {
    const key = cleanKey(boxKey, taskId)
    const running = cleanInFlight.get(key)
    if (running) {
      if (await running) return true
    }
    const box = db.getBox(boxKey)
    if (!box || isMasterBox(box)) return false
    return startCleanup(box, taskId)
  }

  /** Pick a worker and run `command` there, waiting briefly for short commands. */
  async function run(request: RunRequest, options: { signal?: AbortSignal } = {}): Promise<RunResult> {
    const command = typeof request.command === "string" ? request.command : ""
    if (command.trim().length === 0) {
      return failedRun("command is required", {
        box: null,
        task_id: null,
        shell_id: null,
        workdir: null,
        status: null,
        exited: false,
        lease_released: false,
        selected: null,
      })
    }
    if (typeof transport.startShell !== "function") {
      return failedRun("transport cannot start shells", {
        box: null,
        task_id: null,
        shell_id: null,
        workdir: null,
        status: null,
        exited: false,
        lease_released: false,
        selected: null,
      })
    }

    const acquisition: PickRequest = {
      ...request,
      title: request.title || command.slice(0, 60),
      need_paired: true,
      dry_run: false,
    }
    const queued = request.queue === true || (request.queue_wait_ms ?? 0) > 0
    const picked = queued ? await pickOrWait(acquisition, { signal: options.signal }) : pick(acquisition)

    if (!picked.ok || !picked.task) {
      return failedRun(picked.reason, {
        box: null,
        task_id: null,
        shell_id: null,
        workdir: null,
        status: null,
        exited: false,
        lease_released: false,
        selected: null,
        ...(picked.unsatisfiable === true ? { unsatisfiable: true } : {}),
        ...(picked.wait_id !== undefined ? { wait_id: picked.wait_id } : {}),
        ...(picked.retryable === true ? { retryable: true } : {}),
        ...(picked.retry_until_ms !== undefined ? { retry_until_ms: picked.retry_until_ms } : {}),
      })
    }

    const task = picked.task
    if (picked.existing_claim) {
      return {
        ok: true,
        box: task.box_key,
        task_id: task.id,
        shell_id: task.shell_id,
        workdir: request.workdir ?? null,
        status: "running",
        exited: false,
        exit_code: null,
        output_tail: null,
        lease_released: false,
        selected: null,
        reason: "existing claim for claim_key",
        ...(picked.queued_wait_ms !== undefined ? { queued_wait_ms: picked.queued_wait_ms } : {}),
      }
    }

    const selected = picked.selected
    if (!selected) {
      return failedRun(picked.reason, {
        box: null,
        task_id: task.id,
        shell_id: null,
        workdir: null,
        status: null,
        exited: false,
        lease_released: false,
        selected: null,
        ...(picked.unsatisfiable === true ? { unsatisfiable: true } : {}),
      })
    }

    const workdir = selectWorkdir(selected, request)
    // Run inside the task's systemd slice (with the Docker label proxy) and tag
    // the process tree so the reaper can tell this task's processes apart.
    // The committed task row decides the box: `selected` may be null or, for a
    // claim_key retry, describe a box other than the one holding the lease.
    const taskBox = db.getBox(task.box_key)
    const taggedCmd = wrapCommandInTaskScope(task.id, command, {
      dockerProxy: true,
      os: taskBox?.os ?? null,
    })

    let shell: { id: string }
    try {
      shell = await transport.startShell(task.box_key, taggedCmd, workdir)
    } catch (error) {
      const msg = errorMessage(error)
      // A failed start still ends the lease: clean the box before returning so
      // a half-created worktree or proxy socket can never leak into a re-pick.
      release(task.id, { status: "failed", error: msg })
      await waitForClean(task.box_key, task.id)
      return {
        ok: false,
        box: task.box_key,
        task_id: task.id,
        shell_id: null,
        workdir,
        status: "failed",
        exited: true,
        exit_code: null,
        output_tail: null,
        lease_released: true,
        selected,
        reason: "failed to start shell: " + msg,
      }
    }

    // Bind the shell immediately, before the wait loop, so a crash mid-wait
    // still leaves the reaper a shell id to check.
    db.bindShell(task.id, shell.id, now())
    emit()

    const waitMs = Math.max(0, Math.min(MAX_RUN_WAIT_MS, Math.floor(request.wait_ms ?? DEFAULT_RUN_WAIT_MS)))

    if (waitMs > 0 && typeof transport.getShell === "function") {
      const deadline = now() + waitMs
      let info: ShellStatusInfo | null = null
      while (true) {
        try {
          info = await transport.getShell(shell.id)
        } catch {
          info = null
        }
        if (info && info.status !== "running") break
        if (now() >= deadline) break
        await sleep(Math.min(RUN_POLL_MS, Math.max(0, deadline - now())))
      }

      if (info && info.status !== "running") {
        const exitCode = info.exitCode
        const outputTail = await readOutputTail(shell.id)
        const finalStatus = exitCode === 0 ? "done" : "failed"
        release(task.id, {
          status: finalStatus,
          error: finalStatus === "failed" ? "exit " + exitCode : null,
        })
        // Wait for the sweep started by release(): when boxes.run returns, all
        // daemonized children, containers and the proxy socket are already gone.
        await waitForClean(task.box_key, task.id)
        return {
          ok: true,
          box: task.box_key,
          task_id: task.id,
          shell_id: shell.id,
          workdir,
          status: finalStatus,
          exited: true,
          exit_code: exitCode,
          output_tail: outputTail,
          lease_released: true,
          selected,
          reason: picked.reason,
          ...(picked.queued_wait_ms !== undefined ? { queued_wait_ms: picked.queued_wait_ms } : {}),
        }
      }
    }

    return {
      ok: true,
      box: task.box_key,
      task_id: task.id,
      shell_id: shell.id,
      workdir,
      status: "running",
      exited: false,
      exit_code: null,
      output_tail: null,
      lease_released: false,
      selected,
      reason: picked.reason,
      ...(picked.queued_wait_ms !== undefined ? { queued_wait_ms: picked.queued_wait_ms } : {}),
    }
  }

  /** True when the box's latest sample shows almost no CPU work (a silent shell may be stuck). */
  function boxCpuQuiet(box: BoxRow): boolean {
    const sample = db.getLatestSample(box.id)
    if (!sample) return false
    if (sample.cpu_pct != null) return sample.cpu_pct < HUNG_MAX_CPU_PCT
    if (sample.load1 != null) {
      return sample.load1 / Math.max(1, box.cores ?? 1) < HUNG_MAX_LOAD_PER_CORE
    }
    return false
  }

  /** Read a shell's output size, or null when the transport cannot say. */
  async function shellOutputSize(shellId: string, cursor: number): Promise<number | null> {
    if (typeof transport.readShellOutput !== "function") return null
    try {
      const page = await transport.readShellOutput(shellId, { cursor, limit: 1 })
      return page.size
    } catch {
      return null
    }
  }

  /**
   * Ask a box whether anything still belongs to the task: true on ALIVE=1,
   * false on ALIVE=0, null when the probe could not answer (never expire then).
   */
  async function probeTaskAlive(box: BoxRow, taskId: string): Promise<boolean | null> {
    try {
      const out = await transport.runOnBox(box, buildCgroupAliveScript(taskId), { timeoutMs: 5_000 })
      if (out.includes("ALIVE=1")) return true
      if (out.includes("ALIVE=0")) return false
      return null
    } catch {
      return null
    }
  }

  /**
   * Smart reaper. There are no heartbeats: a lease is held by live work.
   *
   * - A bound `boxes.run` shell never expires while it runs.
   * - A manual `pick` is held while any tracked shell (owner or descendant
   *   session) runs, and for `grace_sec` after the last one exits.
   * - Past the grace window the box's own process table decides: a tagged
   *   `OPENCODE_TASK_ID` process keeps the lease, and a legacy lease also
   *   checks for live `opencode-worker` children. Nothing is expired over
   *   possibly-live work.
   */
  async function reapTasks(): Promise<{
    released: number
    expired: number
    hung: number
    cleaned: number
    phantom: number
  }> {
    const counts = { released: 0, expired: 0, hung: 0, cleaned: 0, phantom: 0 }
    if (reapInFlight) return counts
    reapInFlight = true

    try {
      const atMs = now()
      const tasks = db.listTasks({ activeOnly: true })

      for (const task of tasks) {
        const box = db.getBoxById(task.box_id)
        if (!box) continue

        // ---- Case A: a shell is bound (boxes.run).
        if (task.shell_id) {
          if (typeof transport.getShell !== "function") {
            // No liveness API: never expire over a possibly live shell.
            continue
          }

          let shell: ShellStatusInfo
          try {
            shell = await transport.getShell(task.shell_id)
          } catch {
            // Transient API failure: keep the lease.
            continue
          }

          if (shell.status === "exited" || shell.status === "failed") {
            release(task.id, {
              status: shell.exitCode === 0 ? "done" : "failed",
              error: shell.exitCode === 0 ? null : "exit " + shell.exitCode,
            })
            counts.released += 1
            continue
          }

          if (shell.status === "missing") {
            if (!isOnline(box, atMs)) continue
            let alive: boolean | null = null
            try {
              const out = await transport.runOnBox(box, buildCgroupAliveScript(task.id), { timeoutMs: 5_000 })
              if (out.includes("ALIVE=1")) alive = true
              else if (out.includes("ALIVE=0")) alive = false
            } catch {
              alive = null
            }
            if (alive === true) {
              // The process is still there even though the shell record is gone.
              db.recordActivity(task.id, atMs)
            } else if (alive === false) {
              db.expireTask(task.id, atMs, "bound shell missing")
              detachToolActivityForTask(task.id)
              counts.expired += 1
              if (await cleanExpiredBox(box, task.id)) counts.cleaned += 1
            }
            continue
          }

          // ---- Running shell: NEVER expire it, unless it is a phantom.
          const size = await shellOutputSize(task.shell_id, task.last_output_size ?? 0)
          if (size !== null && size > (task.last_output_size ?? 0)) {
            db.updateTaskProgress(task.id, size, atMs)
            db.recordActivity(task.id, atMs)
            continue
          }
          const lastProgress = task.last_progress_at_ms ?? task.created_at_ms
          if (
            (box.os ?? "").toLowerCase() === "linux" &&
            isOnline(box, atMs) &&
            atMs - lastProgress >= PHANTOM_SHELL_GRACE_MS &&
            atMs - task.created_at_ms >= PHANTOM_SHELL_GRACE_MS
          ) {
            const alive = await probeTaskAlive(box, task.id)
            if (alive === false) {
              // The API still says "running" but nothing on the box belongs to
              // this task: a phantom shell must not pin a boxes.run lease.
              db.expireTask(task.id, atMs, "phantom running shell (no live cgroup/process on box)")
              detachToolActivityForTask(task.id)
              counts.expired += 1
              counts.phantom += 1
              if (await cleanExpiredBox(box, task.id)) counts.cleaned += 1
              continue
            }
          }
          if (atMs - lastProgress >= HUNG_AFTER_MS && boxCpuQuiet(box)) {
            // Keep the lease: a live shell must never be stolen from.
            db.setTaskHung(task.id, "no output and low CPU for >= 15m", atMs)
            counts.hung += 1
          }
          db.recordActivity(task.id, atMs)
          continue
        }

        // ---- Case B: a manual pick with no bound shell.
        // Cross-check every tracked shell: a missed shell.exited must not hold
        // the lease forever.
        for (const entry of [...runningShells.values()]) {
          if (entry.taskId !== task.id || entry.boxKey !== task.box_key) continue
          if (typeof transport.getShell !== "function") break
          let shell: ShellStatusInfo
          try {
            shell = await transport.getShell(entry.id)
          } catch {
            continue
          }
          if (shell.status === "running") continue
          runningShells.delete(entry.id)
          const code = shell.status === "exited" && shell.exitCode === 0 ? 0 : (shell.exitCode ?? 1)
          db.recordShellExit(task.id, code, atMs)
          rememberExit(entry.id, code, atMs)
        }

        // Adopt any shell that started on this box before the lease was picked (or before async lineage settled).
        for (const [shId, pre] of [...unattachedShells]) {
          if (pre.boxKey !== task.box_key) continue
          if (!(await isSessionOwnedBy(pre.sessionId, task.owner_session))) continue
          if (typeof transport.getShell === "function") {
            let st: ShellStatusInfo
            try { st = await transport.getShell(shId) } catch { st = { status: "running", exitCode: null } }
            if (st.status !== "running") {
              unattachedShells.delete(shId)
              continue
            }
          }
          attachRunningShell(task.id, pre.id, pre.boxKey, pre.sessionId, pre.startedAtMs, true)
        }
        const tracked: RunningShell[] = []
        for (const entry of [...runningShells.values()]) {
          if (entry.boxKey !== task.box_key) continue
          if (entry.taskId === task.id) {
            tracked.push(entry)
            continue
          }
          if (!entry.sessionId) continue
          if (!(await isSessionOwnedBy(entry.sessionId, task.owner_session))) continue
          if (typeof transport.getShell === "function") {
            let st: ShellStatusInfo
            try {
              st = await transport.getShell(entry.id)
            } catch {
              st = { status: "running", exitCode: null }
            }
            if (st.status !== "running") {
              runningShells.delete(entry.id)
              const code = st.status === "exited" && st.exitCode === 0 ? 0 : (st.exitCode ?? 1)
              db.recordShellExit(entry.taskId, code, atMs)
              rememberExit(entry.id, code, atMs)
              continue
            }
          }
          tracked.push(entry)
        }
        if (tracked.length > 0) {
          // At least one owner/descendant shell is running: HOLD the lease.
          const first = tracked[0]
          const size = await shellOutputSize(first.id, task.last_output_size ?? 0)
          if (size !== null && size > (task.last_output_size ?? 0)) {
            db.updateTaskProgress(task.id, size, atMs)
            db.recordActivity(task.id, atMs)
            continue
          }
          const lastProgress = task.last_progress_at_ms ?? task.created_at_ms
          if (
            (box.os ?? "").toLowerCase() === "linux" &&
            isOnline(box, atMs) &&
            atMs - lastProgress >= PHANTOM_SHELL_GRACE_MS &&
            tracked.every((entry) => atMs - entry.startedAtMs >= PHANTOM_SHELL_GRACE_MS)
          ) {
            const alive = await probeTaskAlive(box, task.id)
            if (alive === false) {
              // An adopted (pre-pick) shell may still be a legacy worker child
              // that predates OPENCODE_TASK_ID tagging: only an explicit
              // BUSY=0 clears it.
              const adopted = tracked.some((entry) => entry.adopted === true)
              let busy: boolean | null = null
              if (adopted) {
                try {
                  const out = await transport.runOnBox(box, buildLegacyWorkerBusyScript(), { timeoutMs: 5_000 })
                  if (out.includes("BUSY=1")) busy = true
                  else if (out.includes("BUSY=0")) busy = false
                } catch {
                  busy = null
                }
              }
              if (!adopted || busy === false) {
                // Evict the confirmed phantom immediately so it stops holding
                // runningShells (e.g. when a sibling shell just silently exited
                // on the same pass and bumped heartbeat_at_ms). Recording exit
                // preserves the full between-commands grace window without
                // releasing prematurely.
                for (const entry of tracked) {
                  runningShells.delete(entry.id)
                  db.recordShellExit(task.id, 1, atMs)
                  rememberExit(entry.id, 1, atMs)
                }
                counts.phantom += 1
                continue
              }
            }
          }
          if (atMs - lastProgress >= HUNG_AFTER_MS && boxCpuQuiet(box)) {
            db.setTaskHung(task.id, "no output and low CPU for >= 15m", atMs)
            counts.hung += 1
          }
          db.recordActivity(task.id, atMs)
          continue
        }

        // Remote file edits and transfers run inside the worker rather than the
        // task's cgroup slice: hold the lease while any tracked call is live.
        if (await hasInFlightToolActivity(task)) {
          if (!isLiveManualTask(db.getTask(task.id))) detachToolActivityForTask(task.id)
          else touchManualTask(task.id, now())
          continue
        }

        // Nothing tracked is running. Old leases do not decide anything: the
        // grace window starts when the last shell or remote tool call finished
        // (or the pick landed).
        const fresh = db.getTask(task.id)
        if (!isLiveManualTask(fresh)) continue
        const graceMs = (fresh.grace_sec ?? DEFAULT_GRACE_SEC) * 1000
        const idleSince = Math.max(fresh.heartbeat_at_ms, fresh.created_at_ms)
        if (atMs - idleSince < graceMs) continue

        if (!isOnline(box, atMs) || isMasterBox(box)) {
          db.expireTask(task.id, atMs, "box offline past grace")
          detachToolActivityForTask(task.id)
          counts.expired += 1
          continue
        }

        // The box is reachable: ask its cgroup, Docker labels and process
        // table what is still running.
        let alive: boolean | null = null
        try {
          const out = await transport.runOnBox(box, buildCgroupAliveScript(task.id), { timeoutMs: 5_000 })
          if (out.includes("ALIVE=1")) alive = true
          else if (out.includes("ALIVE=0")) alive = false
        } catch {
          alive = null
        }
        if (alive === true) {
          // Tagged work is still executing behind the lease.
          db.recordActivity(task.id, atMs)
          continue
        }
        if (alive === null) continue

        // Legacy leases predate OPENCODE_TASK_ID/lineage tracking, so a live
        // worker child still means a run is in flight.
        if (fresh.grace_sec === null) {
          let busy: boolean | null = null
          try {
            const out = await transport.runOnBox(box, buildLegacyWorkerBusyScript(), { timeoutMs: 5_000 })
            if (out.includes("BUSY=1")) busy = true
            else if (out.includes("BUSY=0")) busy = false
          } catch {
            busy = null
          }
          if (busy === true) {
            db.recordActivity(task.id, atMs)
            continue
          }
          if (busy === null) continue
        }

        // Re-check after the async liveness probes: a remote tool call, shell,
        // or explicit release may have landed while the box was being queried.
        const afterProbe = db.getTask(task.id)
        if (!isLiveManualTask(afterProbe)) continue
        if (await hasInFlightToolActivity(afterProbe)) {
          if (!isLiveManualTask(db.getTask(task.id))) detachToolActivityForTask(task.id)
          else touchManualTask(task.id, now())
          continue
        }
        const latest = db.getTask(task.id)
        if (!isLiveManualTask(latest)) continue
        const checkAt = now()
        const latestGraceMs = (latest.grace_sec ?? DEFAULT_GRACE_SEC) * 1000
        const latestIdleSince = Math.max(latest.heartbeat_at_ms, latest.created_at_ms)
        if (checkAt - latestIdleSince < latestGraceMs) continue

        // Nothing is alive behind the lease.
        if (latest.has_run_shell === 1) {
          const ok = latest.last_exit_code === 0
          // release() already flagged the box and started the sweep; await that
          // same promise instead of running cleanExpiredBox a second time.
          const ended = release(task.id, {
            status: ok ? "done" : "failed",
            error: ok ? null : "exit " + latest.last_exit_code,
          })
          if (ended) {
            counts.released += 1
            if (await waitForClean(box.key, task.id)) counts.cleaned += 1
          }
        } else {
          db.expireTask(task.id, checkAt, "idle past grace with no active work")
          detachToolActivityForTask(task.id)
          counts.expired += 1
          if (await cleanExpiredBox(box, task.id)) counts.cleaned += 1
        }
      }

      // Retry any cleanup that an earlier sweep could not finish.
      for (const box of db.listBoxes()) {
        if (box.needs_clean !== 1) continue
        if (db.getActiveTaskIds(box.id).size > 0) continue
        if (!isOnline(box, atMs)) continue
        // A release/shell-exit sweep may still be running for this box; its
        // own promise clears the flag, so do not run a second kill script.
        let sweepPending = false
        for (const key of cleanInFlight.keys()) {
          if (key.startsWith(box.key + ":")) {
            sweepPending = true
            break
          }
        }
        if (sweepPending) continue
        if (await cleanExpiredBox(box)) counts.cleaned += 1
      }

      // A reap pass can release or clean boxes; let queued waiters have them.
      drainWaitQueue()
    } finally {
      reapInFlight = false
    }

    if (
      counts.released > 0 ||
      counts.expired > 0 ||
      counts.hung > 0 ||
      counts.cleaned > 0 ||
      counts.phantom > 0
    ) {
      emit()
    }
    return counts
  }

  /* ---------------------------------------------------------------------- */
  /* Durable maintenance scheduling (prune & automatic GC)                  */
  /* ---------------------------------------------------------------------- */

  function isMaintenanceActive(epoch: number): boolean {
    return poll && started && !stopped && maintenanceEpoch === epoch
  }

  function readMetaTimestamp(key: string): number | null {
    try {
      const raw = db.getMeta(key)
      if (raw === null || raw.trim().length === 0) return null
      const parsed = Number(raw)
      return Number.isFinite(parsed) && parsed >= 0 ? parsed : null
    } catch {
      return null
    }
  }

  function schedulePruneIn(delayMs: number, epoch: number): void {
    if (!isMaintenanceActive(epoch)) return
    if (pruneTimer !== null) clearTimeout(pruneTimer)
    pruneTimer = setTimeout(() => {
      pruneTimer = null
      void runPrunePass(epoch)
    }, clampTimerDelay(delayMs))
    ;(pruneTimer as { unref?: () => void }).unref?.()
  }

  function schedulePruneFromDb(epoch: number): void {
    const remaining = remainingIntervalMs(readMetaTimestamp(LAST_PRUNE_META_KEY), now(), pruneIntervalMs)
    schedulePruneIn(Math.max(pruneStartupDelayMs, remaining), epoch)
  }

  function scheduleAutoGcIn(delayMs: number, epoch: number): void {
    if (!isMaintenanceActive(epoch)) return
    if (gcTimer !== null) clearTimeout(gcTimer)
    gcTimer = setTimeout(() => {
      gcTimer = null
      void runAutoGcPass(epoch)
    }, clampTimerDelay(delayMs))
    ;(gcTimer as { unref?: () => void }).unref?.()
  }

  function scheduleAutoGcFromDb(epoch: number): void {
    const remaining = remainingIntervalMs(readMetaTimestamp(LAST_GC_META_KEY), now(), gcIntervalMs)
    scheduleAutoGcIn(Math.max(gcStartupDelayMs, remaining), epoch)
  }

  function yieldPrune(ms: number, epoch: number): Promise<boolean> {
    if (!isMaintenanceActive(epoch)) return Promise.resolve(false)
    return new Promise<boolean>((resolve) => {
      let settled = false
      let timer: ReturnType<typeof setTimeout> | null = null
      const finish = (ok: boolean) => {
        if (settled) return
        settled = true
        if (timer !== null) {
          clearTimeout(timer)
          timer = null
        }
        if (cancelPruneYield === cancel) cancelPruneYield = null
        resolve(ok)
      }
      const cancel = () => finish(false)
      cancelPruneYield = cancel
      timer = setTimeout(() => finish(isMaintenanceActive(epoch)), clampTimerDelay(ms))
      ;(timer as { unref?: () => void }).unref?.()
    })
  }

  function waitForStartupRefresh(epoch: number): Promise<boolean> {
    const pending = startupRefresh
    if (!pending) return Promise.resolve(isMaintenanceActive(epoch))
    return new Promise<boolean>((resolve) => {
      let settled = false
      let timer: ReturnType<typeof setTimeout> | null = null
      const finish = (ok: boolean) => {
        if (settled) return
        settled = true
        if (timer !== null) {
          clearTimeout(timer)
          timer = null
        }
        if (cancelGcRefreshWait === cancel) cancelGcRefreshWait = null
        resolve(ok)
      }
      const cancel = () => finish(false)
      cancelGcRefreshWait = cancel
      timer = setTimeout(() => finish(isMaintenanceActive(epoch)), clampTimerDelay(gcStartupRefreshWaitMs))
      ;(timer as { unref?: () => void }).unref?.()
      void pending.then(
        () => finish(isMaintenanceActive(epoch)),
        () => finish(isMaintenanceActive(epoch)),
      )
    })
  }

  /**
   * Run one bounded, yielding telemetry prune pass if `last_prune_at_ms` is
   * due. `last_prune_at_ms` is only written once `hasMore` is `false`, so a
   * reload or pass-budget cap resumes draining the remaining backlog cleanly.
   */
  async function runPrunePass(epoch: number): Promise<void> {
    if (!isMaintenanceActive(epoch) || pruneInFlight) return
    pruneInFlight = true
    const owner = `${brokerId}:prune:${++maintenanceSeq}`
    let acquired = false
    let nextDelayMs = pruneIntervalMs
    try {
      const startMs = now()
      const remaining = remainingIntervalMs(readMetaTimestamp(LAST_PRUNE_META_KEY), startMs, pruneIntervalMs)
      if (remaining > 0) {
        nextDelayMs = Math.max(10, remaining)
        return
      }
      const lease = db.tryAcquireMaintenanceLease(PRUNE_LEASE_META_KEY, owner, startMs, pruneLeaseTtlMs)
      if (!lease.acquired) {
        nextDelayMs = leaseRetryDelayMs(lease.expiresAtMs, startMs, maintenanceRetryDelayMs)
        return
      }
      acquired = true
      activePruneLeaseOwner = owner
      let leaseExpiresAtMs = lease.expiresAtMs

      // Re-check under the lease so two brokers waking together do not duplicate work.
      const cutoffNowMs = now()
      const recheck = remainingIntervalMs(readMetaTimestamp(LAST_PRUNE_META_KEY), cutoffNowMs, pruneIntervalMs)
      if (recheck > 0) {
        nextDelayMs = Math.max(10, recheck)
        return
      }

      let hasMore = false
      let stalled = false
      for (let batch = 0; batch < pruneMaxBatchesPerPass; batch++) {
        if (!isMaintenanceActive(epoch)) return
        if (batch > 0) {
          const ok = await yieldPrune(pruneBatchYieldMs, epoch)
          if (!ok || !isMaintenanceActive(epoch)) return
          const atMs = now()
          if (atMs >= leaseExpiresAtMs - pruneLeaseTtlMs / 2) {
            const renewed = db.tryAcquireMaintenanceLease(PRUNE_LEASE_META_KEY, owner, atMs, pruneLeaseTtlMs)
            if (!renewed.acquired) {
              acquired = false
              if (activePruneLeaseOwner === owner) activePruneLeaseOwner = null
              nextDelayMs = leaseRetryDelayMs(renewed.expiresAtMs, atMs, maintenanceRetryDelayMs)
              return
            }
            leaseExpiresAtMs = renewed.expiresAtMs
          }
        }
        const result = db.pruneTelemetryBatch(cutoffNowMs, pruneBatchSize)
        hasMore = result.hasMore
        if (!hasMore) break
        if (result.rawDeleted === 0 && result.tasksDeleted === 0 && result.queueWaitsDeleted === 0) {
          stalled = true
          break
        }
      }

      if (!isMaintenanceActive(epoch)) return
      if (hasMore) {
        nextDelayMs = stalled ? maintenanceRetryDelayMs : pruneContinueDelayMs
        return
      }

      const completedAtMs = now()
      const completed = db.completeMaintenanceLease(PRUNE_LEASE_META_KEY, owner, LAST_PRUNE_META_KEY, completedAtMs)
      acquired = false
      if (activePruneLeaseOwner === owner) activePruneLeaseOwner = null
      if (completed) {
        nextDelayMs = pruneIntervalMs
      } else {
        const rem = remainingIntervalMs(readMetaTimestamp(LAST_PRUNE_META_KEY), now(), pruneIntervalMs)
        nextDelayMs = rem > 0 ? Math.max(10, rem) : maintenanceRetryDelayMs
      }
    } catch {
      // Pruning is best effort; leave last_prune_at_ms untouched and retry later.
      nextDelayMs = maintenanceRetryDelayMs
    } finally {
      if (acquired && activePruneLeaseOwner === owner) {
        activePruneLeaseOwner = null
        try {
          db.releaseMaintenanceLease(PRUNE_LEASE_META_KEY, owner)
        } catch {
          // Database may already be closed; the lease TTL will expire it.
        }
      }
      pruneInFlight = false
      if (isMaintenanceActive(epoch)) {
        schedulePruneIn(nextDelayMs, epoch)
      } else if (poll && started && !stopped && pruneTimer === null) {
        schedulePruneFromDb(maintenanceEpoch)
      }
    }
  }

  /**
   * Run one automatic worktree GC pass if `last_gc_at_ms` is due. Respects
   * every existing opt-out and safety gate (master, `isGcEnabled`, disabled /
   * retired, offline, and `planBoxClean`), runs one box at a time, and records
   * `last_gc_at_ms` only when the pass completes without box errors.
   */
  async function runAutoGcPass(epoch: number): Promise<void> {
    if (!isMaintenanceActive(epoch) || autoGcInFlight) return
    autoGcInFlight = true
    const owner = `${brokerId}:gc:${++maintenanceSeq}`
    let acquired = false
    let nextDelayMs = gcIntervalMs
    try {
      const ready = await waitForStartupRefresh(epoch)
      if (!ready || !isMaintenanceActive(epoch)) return

      const startMs = now()
      const remaining = remainingIntervalMs(readMetaTimestamp(LAST_GC_META_KEY), startMs, gcIntervalMs)
      if (remaining > 0) {
        nextDelayMs = Math.max(10, remaining)
        return
      }
      const lease = db.tryAcquireMaintenanceLease(GC_LEASE_META_KEY, owner, startMs, gcLeaseTtlMs)
      if (!lease.acquired) {
        nextDelayMs = leaseRetryDelayMs(lease.expiresAtMs, startMs, maintenanceRetryDelayMs)
        return
      }
      acquired = true

      const recheck = remainingIntervalMs(readMetaTimestamp(LAST_GC_META_KEY), now(), gcIntervalMs)
      if (recheck > 0) {
        nextDelayMs = Math.max(10, recheck)
        return
      }

      const eligible = db
        .listBoxes()
        .filter((box) => !isMasterBox(box) && isGcEnabled(box) && box.state !== "disabled" && box.state !== "retired")

      let attempted = 0
      let errors = 0
      let skippedOffline = 0
      const shouldAbort = () => !isMaintenanceActive(epoch)

      for (const candidate of eligible) {
        if (!isMaintenanceActive(epoch)) return
        const atMs = now()
        const renewed = db.tryAcquireMaintenanceLease(GC_LEASE_META_KEY, owner, atMs, gcLeaseTtlMs)
        if (!renewed.acquired) {
          acquired = false
          nextDelayMs = leaseRetryDelayMs(renewed.expiresAtMs, atMs, maintenanceRetryDelayMs)
          return
        }

        const fresh = db.getBox(candidate.key)
        if (!fresh || isMasterBox(fresh) || !isGcEnabled(fresh)) continue
        if (fresh.state === "disabled" || fresh.state === "retired") continue
        if (!isOnline(fresh, atMs)) {
          skippedOffline += 1
          continue
        }

        let lostLeaseExpiresAtMs: number | null = null
        const outcome = await runSerializedBoxClean(fresh.id, async () => {
          if (!isMaintenanceActive(epoch)) return "aborted" as const
          const lockAtMs = now()
          const stillOwned = db.tryAcquireMaintenanceLease(GC_LEASE_META_KEY, owner, lockAtMs, gcLeaseTtlMs)
          if (!stillOwned.acquired) {
            lostLeaseExpiresAtMs = stillOwned.expiresAtMs
            return "lost_lease" as const
          }
          const current = db.getBox(candidate.key)
          if (!current || isMasterBox(current) || !isGcEnabled(current)) return "skipped" as const
          if (current.state === "disabled" || current.state === "retired") return "skipped" as const
          if (!isOnline(current, lockAtMs)) return "offline" as const
          try {
            const result = await cleanBox(current, { dry_run: false }, false, shouldAbort)
            if (!isMaintenanceActive(epoch)) return "aborted" as const
            if (!result.skipped_box) {
              await sweepIdleLinuxBox(current, false)
            }
            return result.error ? ("error" as const) : ("ok" as const)
          } catch {
            return "error" as const
          }
        })

        if (outcome === "lost_lease") {
          acquired = false
          nextDelayMs = leaseRetryDelayMs(lostLeaseExpiresAtMs ?? now(), now(), maintenanceRetryDelayMs)
          return
        }
        if (outcome === "aborted" || !isMaintenanceActive(epoch)) return
        if (outcome === "skipped") continue
        if (outcome === "offline") {
          skippedOffline += 1
          continue
        }
        attempted += 1
        if (outcome === "error") errors += 1
      }

      if (!isMaintenanceActive(epoch)) return
      if (errors > 0 || (attempted === 0 && skippedOffline > 0)) {
        nextDelayMs = maintenanceRetryDelayMs
        return
      }
      if (eligible.length === 0 && effectiveLastPollAt() === null) {
        // Initial discovery has not finished yet; avoid stamping an unprobed DB.
        nextDelayMs = maintenanceRetryDelayMs
        return
      }

      const completedAtMs = now()
      const completed = db.completeMaintenanceLease(GC_LEASE_META_KEY, owner, LAST_GC_META_KEY, completedAtMs)
      acquired = false
      if (completed) {
        nextDelayMs = gcIntervalMs
      } else {
        const rem = remainingIntervalMs(readMetaTimestamp(LAST_GC_META_KEY), now(), gcIntervalMs)
        nextDelayMs = rem > 0 ? Math.max(10, rem) : maintenanceRetryDelayMs
      }
    } catch {
      // Automatic GC is best effort; leave last_gc_at_ms untouched and retry later.
      nextDelayMs = maintenanceRetryDelayMs
    } finally {
      if (acquired) {
        try {
          db.releaseMaintenanceLease(GC_LEASE_META_KEY, owner)
        } catch {
          // Database may already be closed; the lease TTL will expire it.
        }
      }
      autoGcInFlight = false
      if (isMaintenanceActive(epoch)) {
        scheduleAutoGcIn(nextDelayMs, epoch)
      } else if (poll && started && !stopped && gcTimer === null) {
        scheduleAutoGcFromDb(maintenanceEpoch)
      }
    }
  }

  function stopMaintenance(): void {
    maintenanceEpoch += 1
    startupRefresh = null
    if (pruneTimer !== null) {
      clearTimeout(pruneTimer)
      pruneTimer = null
    }
    if (gcTimer !== null) {
      clearTimeout(gcTimer)
      gcTimer = null
    }
    const cancelYield = cancelPruneYield
    cancelPruneYield = null
    cancelYield?.()
    const cancelRefresh = cancelGcRefreshWait
    cancelGcRefreshWait = null
    cancelRefresh?.()
    // Prune batches are synchronous, so a stopped pass is strictly paused
    // between batches; release its lease now before a caller can close `db`.
    // An in-flight auto GC keeps its lease until its active remote command
    // settles so a replacement broker cannot overlap it.
    const pruneOwner = activePruneLeaseOwner
    if (pruneOwner !== null) {
      activePruneLeaseOwner = null
      try {
        db.releaseMaintenanceLease(PRUNE_LEASE_META_KEY, pruneOwner)
      } catch {
        // Database may already be closed; the lease TTL will expire it.
      }
    }
  }

  /* ---------------------------------------------------------------------- */
  /* Lifecycle                                                              */
  /* ---------------------------------------------------------------------- */

  function start(): void {
    if (started) return
    const wasStopped = stopped
    started = true
    stopped = false
    startedAtMs = now()
    if (wasStopped) {
      recoverWaitQueue()
    }

    const boxesFile = opts.boxesFile ?? DEFAULT_BOXES_FILE
    if (opts.boxesFile !== undefined || existsSync(boxesFile)) {
      try {
        importBoxesFile(boxesFile)
      } catch {
        // A bad boxes.json must not stop the server from booting.
      }
    }

    if (!poll) return

    const epoch = ++maintenanceEpoch
    const initial = refresh({ repos: true })
      .then(() => {})
      .catch(() => {})
      .finally(() => {
        if (startupRefresh === initial) startupRefresh = null
      })
    startupRefresh = initial

    const add = (fn: () => void, ms: number): void => {
      const timer = setInterval(fn, ms)
      ;(timer as { unref?: () => void }).unref?.()
      timers.push(timer)
    }

    add(() => {
      void refresh().catch(() => {})
    }, TIER_A_INTERVAL_MS)

    add(() => {
      void reapTasks().catch(() => {
        // Reap again next tick.
      })
    }, REAPER_INTERVAL_MS)

    // Schedule hourly prune and automatic GC from persisted last-success
    // timestamps so frequent plugin reloads cannot starve either job.
    schedulePruneFromDb(epoch)
    scheduleAutoGcFromDb(epoch)
  }

  function stop(): void {
    stopped = true
    started = false
    for (const timer of timers) clearInterval(timer)
    timers.length = 0
    stopMaintenance()
    if (detachedTimer !== null) {
      clearTimeout(detachedTimer)
      detachedTimer = null
    }
    // Detach this broker's live tickets into SQLite for a bounded reconnect
    // window, then answer every in-memory caller cleanly (never granting).
    let surviving = new Map<string, number>()
    try {
      surviving = db.detachBrokerWaits(brokerId, now(), reconnectGraceMs)
    } catch {
      // The database may already be closed; callers still settle (not retryable).
    }
    for (const waiter of [...waiters]) {
      settleLocalWaiter(waiter, stoppedResult(surviving.get(waiter.id)))
    }
  }

  // Fence out any tickets left attached by a prior or crashed broker and arm
  // the bounded expiry timer even when callers use `poll: false` without start().
  recoverWaitQueue()

  return {
    db,
    transport,
    dbPath: db.path,
    pollEnabled: poll,
    isPolling: () => poll && started && !stopped && timers.length > 0,
    start,
    stop,
    changeCounts,
    onChange,
    refresh,
    refreshRepos,
    clean,
    pick,
    pickOrWait,
    listWaitQueue,
    cancelWait,
    handleSessionEvent,
    drainWaitQueue,
    run,
    reapTasks,
    register,
    remove,
    setState,
    release,
    cleanupTask: async (boxKey: string, taskId: string) => {
      const running = cleanInFlight.get(cleanKey(boxKey, taskId))
      if (running) return running
      const box = db.getBox(boxKey)
      if (!box || isMasterBox(box)) return false
      // The cleanup already finished (and cleared the flag): nothing left to do.
      if (box.needs_clean !== 1) return true
      return startCleanup(box, taskId)
    },
    wrapShellCommandForSession,
    beginToolActivity,
    endToolActivity,
    beginExecuteCall,
    handleToolEvent,
    handleJobEvent,
    handleShellEvent,
    snapshot,
    snapshotWithTitles,
    getSnapshot,
    importBoxesFile,
  }
}

/* -------------------------------------------------------------------------- */
/* Process-global shared broker                                               */
/* -------------------------------------------------------------------------- */

/** @internal One live broker generation in the process-global registry. */
export interface SharedEntry {
  broker: FleetBroker
  refs: number
  gen?: symbol
  /** Monotonic evaluation order of the module that installed `broker`. */
  seq?: number
  /** The live proxy handed to this entry's holders (cached so its identity is stable). */
  proxy?: FleetBroker
}

interface SharedListenerState {
  listeners: Set<() => void>
  broker: FleetBroker | null
  detach: (() => void) | null
}

function sharedRegistry(): Map<string, SharedEntry> {
  const globalObject = globalThis as unknown as Record<string, unknown>
  let registry = globalObject[SHARED_REGISTRY_KEY] as Map<string, SharedEntry> | undefined
  if (!registry) {
    registry = new Map<string, SharedEntry>()
    globalObject[SHARED_REGISTRY_KEY] = registry
  }
  return registry
}

function sharedListenersMap(): Map<string, SharedListenerState> {
  const globalObject = globalThis as unknown as Record<string, unknown>
  let listeners = globalObject[SHARED_LISTENERS_KEY] as Map<string, SharedListenerState> | undefined
  if (!listeners) {
    listeners = new Map<string, SharedListenerState>()
    globalObject[SHARED_LISTENERS_KEY] = listeners
  }
  return listeners
}

function sharedListeners(key: string): SharedListenerState {
  const all = sharedListenersMap()
  let state = all.get(key)
  if (!state) {
    state = { listeners: new Set<() => void>(), broker: null, detach: null }
    all.set(key, state)
  }
  return state
}

function detachSharedListeners(state: SharedListenerState): void {
  const detach = state.detach
  state.detach = null
  state.broker = null
  if (!detach) return
  try {
    detach()
  } catch {
    // Ignore errors from a stopped or already-disposed broker.
  }
}

/**
 * Keep the single forwarding subscription for `key` attached to whichever
 * broker is currently live, moving every Location's `onChange` listener off a
 * superseded broker onto its replacement (or a revived broker).
 */
function syncSharedListeners(key: string, broker: FleetBroker | null): void {
  const state = sharedListenersMap().get(key)
  if (!state) return
  if (!broker || state.listeners.size === 0) {
    detachSharedListeners(state)
    return
  }
  if (state.broker === broker) return
  detachSharedListeners(state)
  const forward = () => {
    for (const listener of [...state.listeners]) {
      try {
        listener()
      } catch {
        // A broken subscriber must never stop the poller.
      }
    }
  }
  state.detach = broker.onChange(forward)
  state.broker = broker
}

function clearSharedListeners(key: string): void {
  const all = sharedListenersMap()
  const state = all.get(key)
  if (!state) return
  all.delete(key)
  detachSharedListeners(state)
  state.listeners.clear()
}

/**
 * Fingerprint `poller.ts` and its transitive local runtime imports so
 * per-Location re-evaluations of the same source revision (cache eviction or
 * reload query strings) resolve the same generation symbol and share one live
 * broker, while any edit to the broker or its local dependencies produces a
 * new symbol and triggers an upgrade. Falls back to a unique symbol when the
 * source graph cannot be read so an unknown revision is never falsely shared.
 */
function computeModuleGen(): symbol {
  try {
    if (!import.meta.url.startsWith("file:")) return Symbol("opencode-machines-broker-gen")
    const root = realpathSync(fileURLToPath(import.meta.url))
    const rootDir = path.dirname(root)
    const seen = new Map<string, Uint8Array>()
    const visit = (file: string): void => {
      if (seen.has(file)) return
      const content = readFileSync(file)
      seen.set(file, content)
      if (!/\.[cm]?[jt]sx?$/.test(file)) return
      const loader = file.endsWith("tsx")
        ? "tsx"
        : file.endsWith("jsx")
          ? "jsx"
          : /\.[cm]?ts$/.test(file)
            ? "ts"
            : "js"
      const imports = new Bun.Transpiler({ loader, target: "bun" }).scanImports(content)
      for (const item of imports) {
        if (!item.path.startsWith("./") && !item.path.startsWith("../")) continue
        const target = fileURLToPath(new URL(item.path, pathToFileURL(file)))
        if (path.relative(rootDir, target).split(path.sep).includes("node_modules")) continue
        const resolved = Bun.resolveSync(target, path.dirname(file))
        if (path.relative(rootDir, resolved).split(path.sep).includes("node_modules")) continue
        visit(resolved)
      }
    }
    visit(root)
    const hash = createHash("sha256")
    const entries = [...seen.entries()]
      .map(([file, content]) => [path.relative(rootDir, file), content] as const)
      .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
    for (const [rel, content] of entries) {
      hash.update(rel + "\0" + content.byteLength + "\0")
      hash.update(content)
    }
    return Symbol.for("opencode-machines-broker-gen:" + hash.digest("hex"))
  } catch {
    return Symbol("opencode-machines-broker-gen")
  }
}

function nextModuleSeq(): number {
  const globalObject = globalThis as unknown as Record<string, unknown>
  const current = typeof globalObject[SHARED_SEQ_KEY] === "number" ? (globalObject[SHARED_SEQ_KEY] as number) : 0
  const next = current + 1
  globalObject[SHARED_SEQ_KEY] = next
  return next
}

/**
 * One broker (and one SQLite connection) per database path, reference-counted
 * so every OpenCode project Location can hold it and the last one closes it.
 */
const MODULE_GEN = computeModuleGen()
const MODULE_SEQ = nextModuleSeq()

/**
 * @internal Test-only: the process-global registry, so a unit test can
 * simulate a hot-reload generation swap or a disposal without a real reload.
 */
export function __sharedBrokerRegistryForTests(): Map<string, SharedEntry> {
  return sharedRegistry()
}

function installSharedEntry(
  registry: Map<string, SharedEntry>,
  key: string,
  opts: PluginOptions | undefined,
): SharedEntry {
  const broker = createBroker(opts)
  broker.start()
  const entry: SharedEntry = { broker, refs: 0, gen: MODULE_GEN, seq: MODULE_SEQ }
  registry.set(key, entry)
  syncSharedListeners(key, broker)
  return entry
}

/**
 * A broker handle that always forwards to whatever broker the registry holds
 * for its database path. A hot reload replaces the entry (and stops the old
 * broker), but every Location keeps its handle; without forwarding they would
 * all keep talking to the stopped generation and look frozen while another
 * process kept polling the shared SQLite file. When the registry entry is gone
 * (a newer Location disposed and closed it) an active holder lazily revives a
 * fresh generation instead of being stranded with a dead poller.
 */
function createLiveBrokerProxy(
  current: () => FleetBroker,
  replacement?: (previous: FleetBroker) => FleetBroker | null,
  onChange?: (listener: () => void) => () => void,
): FleetBroker {
  const cancelDetachedOnAbort = (broker: FleetBroker, waitId: string): void => {
    try {
      broker.cancelWait({ id: waitId }, "queue wait aborted")
    } catch {
      // Best effort: the detached ticket still expires at retry_until_ms.
    }
  }

  const forwardPickOrWait = async (
    request: PickRequest,
    opts?: { signal?: AbortSignal; onEnqueue?: (waitId: string) => void },
  ): Promise<PickResult> => {
    let target = current()
    let nextRequest = request
    let reportedWaitId: string | null = null
    const wrappedOpts = opts?.onEnqueue
      ? {
          ...opts,
          onEnqueue: (waitId: string) => {
            if (reportedWaitId === waitId) return
            reportedWaitId = waitId
            opts.onEnqueue?.(waitId)
          },
        }
      : opts
    for (let attempt = 0; ; attempt++) {
      const result = await target.pickOrWait(nextRequest, wrappedOpts)
      if (!replacement || result.ok || !result.retryable || !result.wait_id || attempt >= MAX_PROXY_REATTACHES) {
        return result
      }
      const next = replacement(target)
      if (!next) return result
      if (opts?.signal?.aborted) {
        cancelDetachedOnAbort(next, result.wait_id)
        return withdrawnResult("queue wait aborted", result.wait_id)
      }
      target = next
      nextRequest = { ...nextRequest, wait_id: result.wait_id }
    }
  }

  const forwardRun = async (request: RunRequest, opts?: { signal?: AbortSignal }): Promise<RunResult> => {
    let target = current()
    let nextRequest = request
    for (let attempt = 0; ; attempt++) {
      const result = await target.run(nextRequest, opts)
      // Re-attach only when the wait stopped before claiming a lease or starting a shell.
      if (
        !replacement ||
        result.ok ||
        !result.retryable ||
        !result.wait_id ||
        result.task_id !== null ||
        result.shell_id !== null ||
        attempt >= MAX_PROXY_REATTACHES
      ) {
        return result
      }
      const next = replacement(target)
      if (!next) return result
      if (opts?.signal?.aborted) {
        cancelDetachedOnAbort(next, result.wait_id)
        return {
          ok: false,
          box: null,
          task_id: null,
          shell_id: null,
          workdir: null,
          status: null,
          exited: false,
          exit_code: null,
          output_tail: null,
          lease_released: false,
          selected: null,
          reason: "queue wait aborted",
          wait_id: result.wait_id,
        }
      }
      target = next
      nextRequest = { ...nextRequest, wait_id: result.wait_id }
    }
  }

  return new Proxy({} as FleetBroker, {
    get(_target, property) {
      if (replacement && property === "pickOrWait") return forwardPickOrWait
      if (replacement && property === "run") return forwardRun
      if (onChange && property === "onChange") return onChange
      const broker = current()
      const value = Reflect.get(broker as object, property, broker)
      // Bind methods to the real broker so `this` never points at the proxy.
      return typeof value === "function" ? (value as (...args: unknown[]) => unknown).bind(broker) : value
    },
    has(_target, property) {
      return property in (current() as object)
    },
    ownKeys() {
      return Reflect.ownKeys(current() as object)
    },
    getOwnPropertyDescriptor(_target, property) {
      const descriptor = Reflect.getOwnPropertyDescriptor(current() as object, property)
      return descriptor ? { ...descriptor, configurable: true } : undefined
    },
  })
}

function sharedHoldersMap(): Map<string, Set<symbol>> {
  const globalObject = globalThis as unknown as Record<string, unknown>
  let holders = globalObject[SHARED_HOLDERS_KEY] as Map<string, Set<symbol>> | undefined
  if (!holders) {
    holders = new Map<string, Set<symbol>>()
    globalObject[SHARED_HOLDERS_KEY] = holders
  }
  return holders
}

/**
 * Every live, unreleased `getSharedBroker` handle for a database path, across
 * every module generation. A reload replaces the registry entry, but it must
 * never forget the Locations loaded by an older module: their references are
 * what keep the shared poller alive.
 */
function sharedHolders(key: string): Set<symbol> {
  const all = sharedHoldersMap()
  let holders = all.get(key)
  if (!holders) {
    holders = new Set<symbol>()
    all.set(key, holders)
  }
  return holders
}

/** @internal Test-only: the process-global cross-generation holder map. */
export function __sharedBrokerHoldersForTests(): Map<string, Set<symbol>> {
  return sharedHoldersMap()
}

export function getSharedBroker(opts?: PluginOptions): { broker: FleetBroker; releaseRef(): void } {
  const registry = sharedRegistry()
  const key = resolveDbPath(opts?.dbPath)

  const holder = Symbol("opencode-machines-holder")
  const holders = sharedHolders(key)
  holders.add(holder)

  let entry = registry.get(key)
  if (!entry || (entry.gen !== MODULE_GEN && (entry.seq === undefined || MODULE_SEQ >= entry.seq))) {
    const previous = entry
    try {
      if (previous) {
        // A newer module generation takes the entry over, but the holders of the
        // older generation stay counted: drop only the timers, never the refs.
        try { previous.broker.stop() } catch {}
      }
      entry = installSharedEntry(registry, key, opts)
    } catch (error) {
      holders.delete(holder)
      if (holders.size === 0) {
        const allHolders = sharedHoldersMap()
        if (allHolders.get(key) === holders) allHolders.delete(key)
      } else if (previous && registry.get(key) === previous) {
        try { previous.broker.start() } catch {}
      }
      throw error
    }
  } else {
    syncSharedListeners(key, entry.broker)
  }
  // The registry refcount is the process-wide holder count, not one generation's.
  entry.refs = holders.size

  let released = false
  /** The broker this handle last reached, kept so a released handle still answers. */
  let lastKnownBroker = entry.broker

  const currentBroker = (): FleetBroker => {
    const active = holders.size > 0
    const current = registry.get(key)
    if (current) {
      lastKnownBroker = current.broker
      if (active) syncSharedListeners(key, current.broker)
      // A still-live holder must never be stranded on a stopped poll timer:
      // anything (a stale stop(), a disposed generation) can stop it, so the
      // next access restarts a poll:true broker.
      if (
        active &&
        current.broker.pollEnabled === true &&
        typeof current.broker.isPolling === "function" &&
        !current.broker.isPolling()
      ) {
        try { current.broker.start() } catch {}
      }
      return current.broker
    }
    if (!active) return lastKnownBroker
    // The entry was disposed while holders (of any generation) remain: revive
    // a fresh generation for the same database path instead of staying dead.
    const revived = installSharedEntry(registry, key, opts)
    revived.refs = holders.size
    lastKnownBroker = revived.broker
    return revived.broker
  }

  const replacementBroker = (previous: FleetBroker): FleetBroker | null => {
    // When the last holder closed (e.g. single-Location reload, disable, or
    // shutdown), do not revive; return the retryable result so callers never hang.
    if (holders.size === 0) return null
    const current = registry.get(key)
    if (current && current.broker === previous) return null
    const next = currentBroker()
    return next === previous ? null : next
  }

  const subscribeChange = (listener: () => void): (() => void) => {
    if (holders.size === 0) return lastKnownBroker.onChange(listener)
    const target = currentBroker()
    const state = sharedListeners(key)
    state.listeners.add(listener)
    syncSharedListeners(key, target)
    let removed = false
    return () => {
      if (removed) return
      removed = true
      state.listeners.delete(listener)
      if (state.listeners.size > 0) return
      detachSharedListeners(state)
      const all = sharedListenersMap()
      if (all.get(key) === state) all.delete(key)
    }
  }

  const broker = entry.proxy ?? (entry.proxy = createLiveBrokerProxy(currentBroker, replacementBroker, subscribeChange))
  return {
    broker,
    releaseRef(): void {
      if (released) return
      released = true
      holders.delete(holder)
      const current = registry.get(key)
      if (current) {
        current.refs = holders.size
        // Other Locations, including ones from earlier module generations,
        // still hold this broker: keep its poll timer alive.
        if (holders.size > 0) return
        registry.delete(key)
        lastKnownBroker = current.broker
        clearSharedListeners(key)
        try { current.broker.stop() } catch {}
        try {
          current.broker.db.close()
        } catch {
          // Already closed by the owner.
        }
      }
      if (holders.size === 0) {
        clearSharedListeners(key)
        const allHolders = sharedHoldersMap()
        if (allHolders.get(key) === holders) allHolders.delete(key)
      }
    },
  }
}
