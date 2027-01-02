/**
 * FleetDb — the authoritative SQLite store for the OpenCode Machines plugin.
 *
 * One connection is opened per process against a private file (0600). Statements
 * that must stay consistent across multiple writes (claim + fence, expiry +
 * lock release, checkout replacement) run inside BEGIN IMMEDIATE so another
 * process waits instead of observing a half-applied lease.
 */
import { Database } from "bun:sqlite"
import { randomBytes } from "node:crypto"
import { chmodSync, mkdirSync } from "node:fs"
import { homedir } from "node:os"
import path from "node:path"
import {
  DEFAULT_GRACE_SEC,
  DEFAULT_STATS_WINDOW_MS,
  MAX_DETACHED_WAITS,
  MAX_WAIT_GRANT_ROWS,
  RAW_RETENTION_MS,
  SNAPSHOT_HISTORY_LIMIT,
  STALE_AFTER_MS,
  TASK_RETENTION_MS,
  TIER_A_INTERVAL_MS,
  classifyBoxSize,
  WAIT_GRANT_RETENTION_MS,
  defaultSlots,
  isMasterBox,
  normalizeRepoSlug,
} from "./types.ts"
import type {
  BoxCandidate,
  BoxRole,
  BoxRow,
  BoxSize,
  BoxState,
  BoxTransport,
  CheckoutRow,
  ClaimStats,
  FleetSizingStats,
  FleetSnapshot,
  LoadRollup,
  LoadSample,
  QueueWaitOutcome,
  QueueWaitStats,
  RegisterBoxInput,
  SnapshotBox,
  TaskMode,
  TaskRepoRow,
  TaskRow,
  TaskStatus,
  WaitQueueEntry,
  WaitRow,
} from "./types.ts"

/** Values bun:sqlite accepts as bound parameters. */
type SqlValue = string | number | bigint | boolean | null | Uint8Array

/** Default database location, shared with the rest of the plugin. */
const DEFAULT_DB_PATH = path.join(homedir(), ".local/share/opencode-machines/fleet.db")

/** Master boxes (local/role master) must never be assigned work. */
const MASTER_TASK_ABORT = "master box cannot be assigned tasks"

/** Default row budget per bounded `pruneTelemetryBatch()` transaction. */
export const DEFAULT_PRUNE_BATCH_SIZE = 2_000

/**
 * Schema is created idempotently on every open. Every object is prefixed
 * `_fleet_` so the store can share a file if it is ever embedded elsewhere.
 */
const SCHEMA_SQL = `
CREATE TABLE IF NOT EXISTS _fleet_meta (
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL,
  updated_at_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS _fleet_box (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  key TEXT NOT NULL UNIQUE,
  name TEXT NOT NULL,
  is_master INTEGER NOT NULL DEFAULT 0 CHECK (is_master IN (0, 1)),
  machine_uid TEXT,
  transport TEXT NOT NULL CHECK (transport IN ('paired','ssh','local')),
  address TEXT,
  role TEXT NOT NULL DEFAULT 'worker' CHECK (role IN ('worker','monitor','master')),
  state TEXT NOT NULL DEFAULT 'active' CHECK (state IN ('active','draining','disabled','retired')),
  os TEXT,
  arch TEXT,
  cores INTEGER,
  ram_bytes INTEGER,
  disk_bytes INTEGER,
  max_slots INTEGER,
  load_ceiling REAL,
  tags_json TEXT NOT NULL DEFAULT '[]',
  scan_roots_json TEXT NOT NULL DEFAULT '["~/projects"]',
  boot_id TEXT,
  home_dir TEXT,
  worker_version TEXT,
  connection_type TEXT,
  connection_path TEXT,
  connection_rtt_ms REAL,
  last_seen_ms INTEGER,
  last_repo_scan_ms INTEGER,
  last_error TEXT,
  notes TEXT,
  gc_enabled INTEGER CHECK (gc_enabled IS NULL OR gc_enabled IN (0, 1)),
  needs_clean INTEGER NOT NULL DEFAULT 0 CHECK (needs_clean IN (0, 1)),
  dirty_reason TEXT,
  created_at_ms INTEGER NOT NULL,
  updated_at_ms INTEGER NOT NULL,
  CHECK (NOT (key = 'local' AND is_master = 0)),
  CHECK (NOT (transport = 'local' AND is_master = 0))
);

CREATE TABLE IF NOT EXISTS _fleet_load_15s (
  box_id INTEGER NOT NULL REFERENCES _fleet_box(id) ON DELETE CASCADE,
  at_ms INTEGER NOT NULL,
  load1 REAL,
  load5 REAL,
  load15 REAL,
  cpu_pct REAL,
  mem_used INTEGER,
  mem_avail INTEGER,
  mem_total INTEGER,
  pressure TEXT,
  psi_some REAL,
  psi_full REAL,
  disk_free INTEGER,
  disk_total INTEGER,
  ext_claims INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (box_id, at_ms)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS _fleet_checkout (
  box_id INTEGER NOT NULL REFERENCES _fleet_box(id) ON DELETE CASCADE,
  path TEXT NOT NULL,
  common_git_dir TEXT,
  repo_slug TEXT NOT NULL,
  remote_url TEXT,
  branch TEXT,
  head_sha TEXT,
  dirty INTEGER NOT NULL DEFAULT 0,
  dirty_count INTEGER NOT NULL DEFAULT 0,
  is_worktree INTEGER NOT NULL DEFAULT 0,
  owner_session TEXT,
  last_used_at_ms INTEGER,
  checked_at_ms INTEGER NOT NULL,
  PRIMARY KEY (box_id, path)
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS _fleet_idx_checkout_repo_sha ON _fleet_checkout (repo_slug, head_sha);
CREATE INDEX IF NOT EXISTS _fleet_idx_checkout_box_repo ON _fleet_checkout (box_id, repo_slug);

CREATE TABLE IF NOT EXISTS _fleet_task (
  id TEXT PRIMARY KEY,
  claim_key TEXT UNIQUE,
  box_id INTEGER NOT NULL REFERENCES _fleet_box(id) ON DELETE CASCADE,
  title TEXT NOT NULL,
  kind TEXT,
  owner_session TEXT,
  owner_agent TEXT,
  shell_id TEXT,
  mode TEXT NOT NULL DEFAULT 'exclusive' CHECK (mode IN ('exclusive','readonly')),
  est_ram_bytes INTEGER NOT NULL DEFAULT 0,
  est_cores REAL NOT NULL DEFAULT 1,
  status TEXT NOT NULL DEFAULT 'claimed' CHECK (status IN ('claimed','running','done','failed','cancelled','expired')),
  fence INTEGER NOT NULL DEFAULT 1,
  created_at_ms INTEGER NOT NULL,
  heartbeat_at_ms INTEGER NOT NULL,
  lease_expires_at_ms INTEGER NOT NULL,
  grace_sec INTEGER,
  has_run_shell INTEGER NOT NULL DEFAULT 0,
  last_exit_code INTEGER,
  ended_at_ms INTEGER,
  error TEXT,
  last_output_size INTEGER,
  last_progress_at_ms INTEGER,
  hung_since_ms INTEGER,
  hung_reason TEXT
);

CREATE INDEX IF NOT EXISTS _fleet_idx_task_box_status ON _fleet_task (box_id, status);
CREATE INDEX IF NOT EXISTS _fleet_idx_task_status_lease ON _fleet_task (status, lease_expires_at_ms);
CREATE INDEX IF NOT EXISTS _fleet_idx_task_shell ON _fleet_task (shell_id);
CREATE INDEX IF NOT EXISTS _fleet_idx_task_ended ON _fleet_task (ended_at_ms);

CREATE TABLE IF NOT EXISTS _fleet_queue_wait (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  size TEXT NOT NULL CHECK (size IN ('small','large')),
  pinned INTEGER NOT NULL DEFAULT 0 CHECK (pinned IN (0, 1)),
  outcome TEXT NOT NULL CHECK (outcome IN ('granted','timeout','cancelled','stopped')),
  enqueued_at_ms INTEGER NOT NULL,
  ended_at_ms INTEGER NOT NULL,
  waited_ms INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS _fleet_idx_queue_wait_ended ON _fleet_queue_wait (ended_at_ms);

CREATE TABLE IF NOT EXISTS _fleet_task_repo (
  task_id TEXT NOT NULL REFERENCES _fleet_task(id) ON DELETE CASCADE,
  repo_slug TEXT NOT NULL,
  checkout_path TEXT,
  target_commit TEXT,
  target_branch TEXT,
  mode TEXT NOT NULL DEFAULT 'exclusive' CHECK (mode IN ('exclusive','readonly')),
  active_lock INTEGER NOT NULL DEFAULT 1 CHECK (active_lock IN (0, 1)),
  PRIMARY KEY (task_id, repo_slug)
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS _fleet_idx_task_repo_checkout ON _fleet_task_repo (checkout_path, active_lock);

CREATE TABLE IF NOT EXISTS _fleet_wait (
  id TEXT PRIMARY KEY,
  seq INTEGER NOT NULL UNIQUE,
  claim_key TEXT,
  session_id TEXT,
  size TEXT NOT NULL CHECK (size IN ('small','large')),
  mode TEXT NOT NULL DEFAULT 'exclusive' CHECK (mode IN ('exclusive','readonly')),
  is_long INTEGER NOT NULL DEFAULT 0 CHECK (is_long IN (0, 1)),
  box_key TEXT,
  title TEXT NOT NULL DEFAULT '',
  kind TEXT,
  request_json TEXT NOT NULL,
  enqueued_at_ms INTEGER NOT NULL,
  deadline_ms INTEGER NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('attached','detached')),
  owner_broker TEXT,
  detached_at_ms INTEGER,
  reconnect_until_ms INTEGER,
  blocked_reason TEXT,
  updated_at_ms INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS _fleet_idx_wait_state_deadline ON _fleet_wait (state, deadline_ms);
CREATE INDEX IF NOT EXISTS _fleet_idx_wait_reconnect ON _fleet_wait (reconnect_until_ms);
CREATE INDEX IF NOT EXISTS _fleet_idx_wait_session ON _fleet_wait (session_id);
CREATE UNIQUE INDEX IF NOT EXISTS _fleet_idx_wait_claim_key ON _fleet_wait (claim_key) WHERE claim_key IS NOT NULL;

CREATE TABLE IF NOT EXISTS _fleet_wait_grant (
  size TEXT NOT NULL CHECK (size IN ('small','large')),
  session_id TEXT NOT NULL,
  grant_seq INTEGER NOT NULL,
  updated_at_ms INTEGER NOT NULL,
  PRIMARY KEY (size, session_id)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS _fleet_idx_wait_grant_seq ON _fleet_wait_grant (grant_seq);
CREATE INDEX IF NOT EXISTS _fleet_idx_wait_grant_updated ON _fleet_wait_grant (updated_at_ms);

-- Hard master exclusion: a task row can never reference a box that is the
-- master, locally hosted, or labelled master. The ranker also refuses these,
-- but the invariant is enforced here so a bug in the ranker cannot leak work.
CREATE TRIGGER IF NOT EXISTS trg_no_master_task_ins
BEFORE INSERT ON _fleet_task
BEGIN
  SELECT RAISE(ABORT, '${MASTER_TASK_ABORT}')
  WHERE EXISTS (
    SELECT 1 FROM _fleet_box
    WHERE id = NEW.box_id
      AND (is_master = 1 OR transport = 'local' OR role = 'master' OR key = 'local')
  );
END;

CREATE TRIGGER IF NOT EXISTS trg_no_master_task_upd
BEFORE UPDATE OF box_id ON _fleet_task
BEGIN
  SELECT RAISE(ABORT, '${MASTER_TASK_ABORT}')
  WHERE EXISTS (
    SELECT 1 FROM _fleet_box
    WHERE id = NEW.box_id
      AND (is_master = 1 OR transport = 'local' OR role = 'master' OR key = 'local')
  );
END;
`

interface RawBox {
  id: number
  key: string
  name: string
  is_master: number
  machine_uid: string | null
  transport: BoxTransport
  address: string | null
  role: BoxRole
  state: BoxState
  os: string | null
  arch: string | null
  cores: number | null
  ram_bytes: number | null
  disk_bytes: number | null
  max_slots: number | null
  load_ceiling: number | null
  tags_json: string
  scan_roots_json: string
  boot_id: string | null
  home_dir: string | null
  worker_version: string | null
  connection_type: string | null
  connection_path: string | null
  connection_rtt_ms: number | null
  last_seen_ms: number | null
  last_repo_scan_ms: number | null
  last_error: string | null
  notes: string | null
  gc_enabled: number | null
  needs_clean: number
  dirty_reason: string | null
  created_at_ms: number
  updated_at_ms: number
}

/** Parse a JSON string column into a string array, tolerating corrupt rows. */
function parseStringArray(raw: string): string[] {
  try {
    const value = JSON.parse(raw)
    if (!Array.isArray(value)) return []
    return value.filter((item): item is string => typeof item === "string")
  } catch {
    return []
  }
}

function toBoxRow(raw: RawBox): BoxRow {
  return {
    id: raw.id,
    key: raw.key,
    name: raw.name,
    is_master: raw.is_master,
    machine_uid: raw.machine_uid,
    transport: raw.transport,
    address: raw.address,
    role: raw.role,
    state: raw.state,
    os: raw.os,
    arch: raw.arch,
    cores: raw.cores,
    ram_bytes: raw.ram_bytes,
    disk_bytes: raw.disk_bytes,
    max_slots: raw.max_slots,
    load_ceiling: raw.load_ceiling,
    tags: parseStringArray(raw.tags_json),
    scan_roots: parseStringArray(raw.scan_roots_json),
    boot_id: raw.boot_id,
    home_dir: raw.home_dir ?? null,
    worker_version: raw.worker_version,
    connection_type: raw.connection_type,
    connection_path: raw.connection_path,
    connection_rtt_ms: raw.connection_rtt_ms,
    last_seen_ms: raw.last_seen_ms,
    last_repo_scan_ms: raw.last_repo_scan_ms,
    last_error: raw.last_error,
    notes: raw.notes,
    // NULL = auto (Linux workers only); 0 = off; 1 = on.
    gc_enabled: raw.gc_enabled === null || raw.gc_enabled === undefined ? null : Number(raw.gc_enabled),
    needs_clean: raw.needs_clean === 1 ? 1 : 0,
    dirty_reason: raw.dirty_reason ?? null,
    created_at_ms: raw.created_at_ms,
    updated_at_ms: raw.updated_at_ms,
  }
}

/** Checkout rows reach callers with an explicit null when never used. */
function toCheckoutRow(raw: CheckoutRow): CheckoutRow {
  return { ...raw, last_used_at_ms: raw.last_used_at_ms ?? null }
}

/** Raw task row: every TaskRow field except the nested repos, plus box_key. */
type RawTask = Omit<TaskRow, "repos">

/** Pick an incoming value when supplied (including explicit null), else fall back. */
function pick<T>(incoming: T | undefined, fallback: T): T {
  return incoming === undefined ? fallback : incoming
}

interface RawQueueWait {
  size: BoxSize
  pinned: number
  outcome: QueueWaitOutcome
  waited_ms: number
}

interface RawTaskSizing {
  id: string
  box_id: number
  shell_id: string | null
  mode: TaskMode
  status: TaskStatus
  created_at_ms: number
  heartbeat_at_ms: number
  ended_at_ms: number | null
  grace_sec: number | null
  has_run_shell: number
  cores: number | null
  ram_bytes: number | null
}

/** Nearest-rank percentile over a pre-sorted ascending array (null when empty). */
function percentile(sorted: readonly number[], p: number): number | null {
  if (sorted.length === 0) return null
  const index = Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1))
  return sorted[index]
}

function summarizeQueueWaits(
  settled: readonly RawQueueWait[],
  live: readonly Pick<WaitQueueEntry, "waited_ms">[],
): QueueWaitStats {
  let granted = 0
  let timedOut = 0
  let cancelled = 0
  let stopped = 0
  let pinned = 0
  let totalMs = 0
  let unpinnedTotalMs = 0
  let unpinnedCount = 0
  let unpinnedMaxMs: number | null = null
  const durations: number[] = []

  for (const row of settled) {
    const waited = Math.max(0, row.waited_ms)
    durations.push(waited)
    totalMs += waited
    if (row.outcome === "granted") granted += 1
    else if (row.outcome === "timeout") timedOut += 1
    else if (row.outcome === "stopped") stopped += 1
    else cancelled += 1

    if (row.pinned === 1) {
      pinned += 1
    } else {
      unpinnedCount += 1
      unpinnedTotalMs += waited
      unpinnedMaxMs = unpinnedMaxMs === null ? waited : Math.max(unpinnedMaxMs, waited)
    }
  }

  durations.sort((a, b) => a - b)

  let currentMaxMs: number | null = null
  for (const waiter of live) {
    const waited = Math.max(0, waiter.waited_ms)
    currentMaxMs = currentMaxMs === null ? waited : Math.max(currentMaxMs, waited)
  }

  const count = durations.length
  return {
    count,
    granted,
    timed_out: timedOut,
    cancelled,
    stopped,
    pinned,
    total_ms: totalMs,
    avg_ms: count > 0 ? Math.round(totalMs / count) : null,
    p50_ms: percentile(durations, 50),
    p95_ms: percentile(durations, 95),
    max_ms: count > 0 ? durations[count - 1] : null,
    unpinned_avg_ms: unpinnedCount > 0 ? Math.round(unpinnedTotalMs / unpinnedCount) : null,
    unpinned_max_ms: unpinnedMaxMs,
    current_count: live.length,
    current_max_ms: currentMaxMs,
  }
}

function summarizeClaims(
  rows: readonly RawTaskSizing[],
  nowMs: number,
  sinceMs: number,
  activeShellTaskIds: ReadonlySet<string>,
): ClaimStats {
  const hasWindow = nowMs > sinceMs
  let ended = 0
  let runCount = 0
  let pickCount = 0
  let exclusiveCount = 0
  let expiredCount = 0
  let graceEndedCount = 0
  let unusedPickCount = 0
  let claimedTotalMs = 0
  let idleTailTotalMs = 0
  let idleTailMaxMs: number | null = null
  let exclClaimedInWindowMs = 0
  let exclIdleInWindowMs = 0
  let activeCount = 0
  let activePickCount = 0
  let activeClaimedTotalMs = 0
  let activeIdleTotalMs = 0
  let activeIdleMaxMs: number | null = null
  const claimedDurationsMs: number[] = []

  for (const row of rows) {
    const isActive = row.status === "claimed" || row.status === "running"
    const isPick = row.shell_id === null
    const idleStartMs = Math.max(row.heartbeat_at_ms, row.created_at_ms)

    if (isActive) {
      activeCount += 1
      if (isPick) activePickCount += 1
      activeClaimedTotalMs += Math.max(0, nowMs - row.created_at_ms)
      const isIdlePick = isPick && !activeShellTaskIds.has(row.id)
      if (isIdlePick) {
        const idleMs = Math.max(0, nowMs - idleStartMs)
        activeIdleTotalMs += idleMs
        activeIdleMaxMs = activeIdleMaxMs === null ? idleMs : Math.max(activeIdleMaxMs, idleMs)
      }
      if (hasWindow && row.mode === "exclusive") {
        exclClaimedInWindowMs += Math.max(0, nowMs - Math.max(row.created_at_ms, sinceMs))
        if (isIdlePick) {
          exclIdleInWindowMs += Math.max(0, nowMs - Math.max(idleStartMs, sinceMs))
        }
      }
      continue
    }

    if (!hasWindow || row.ended_at_ms === null) continue
    const endMs = row.ended_at_ms
    const claimedMs = Math.max(0, endMs - row.created_at_ms)
    ended += 1
    claimedTotalMs += claimedMs
    claimedDurationsMs.push(claimedMs)
    if (row.mode === "exclusive") exclusiveCount += 1
    if (row.status === "expired") expiredCount += 1

    if (isPick) {
      pickCount += 1
      if (Number(row.has_run_shell ?? 0) === 0) unusedPickCount += 1
      const idleTailMs = Math.max(0, endMs - idleStartMs)
      idleTailTotalMs += idleTailMs
      idleTailMaxMs = idleTailMaxMs === null ? idleTailMs : Math.max(idleTailMaxMs, idleTailMs)
      const graceMs = (row.grace_sec ?? DEFAULT_GRACE_SEC) * 1000
      if (graceMs > 0 && idleTailMs >= graceMs) graceEndedCount += 1
    } else {
      runCount += 1
    }

    if (row.mode === "exclusive") {
      const overlapEnd = Math.min(endMs, nowMs)
      exclClaimedInWindowMs += Math.max(0, overlapEnd - Math.max(row.created_at_ms, sinceMs))
      if (isPick) {
        exclIdleInWindowMs += Math.max(0, overlapEnd - Math.max(idleStartMs, sinceMs))
      }
    }
  }

  claimedDurationsMs.sort((a, b) => a - b)
  const toSec = (ms: number) => Math.round(ms / 1000)
  const p50 = percentile(claimedDurationsMs, 50)
  const p95 = percentile(claimedDurationsMs, 95)

  return {
    ended,
    run_count: runCount,
    pick_count: pickCount,
    exclusive_count: exclusiveCount,
    expired_count: expiredCount,
    grace_ended_count: graceEndedCount,
    unused_pick_count: unusedPickCount,
    claimed_sec_total: toSec(claimedTotalMs),
    claimed_sec_avg: ended > 0 ? toSec(claimedTotalMs / ended) : null,
    claimed_sec_p50: p50 !== null ? toSec(p50) : null,
    claimed_sec_p95: p95 !== null ? toSec(p95) : null,
    claimed_sec_max: ended > 0 ? toSec(claimedDurationsMs[ended - 1]) : null,
    idle_tail_sec_total: toSec(idleTailTotalMs),
    pick_idle_tail_sec_avg: pickCount > 0 ? toSec(idleTailTotalMs / pickCount) : null,
    idle_tail_sec_max: idleTailMaxMs !== null ? toSec(idleTailMaxMs) : null,
    exclusive_claimed_sec_in_window: toSec(exclClaimedInWindowMs),
    exclusive_idle_tail_sec_in_window: toSec(exclIdleInWindowMs),
    active_count: activeCount,
    active_pick_count: activePickCount,
    active_claimed_sec_total: toSec(activeClaimedTotalMs),
    active_idle_sec_total: toSec(activeIdleTotalMs),
    active_idle_sec_max: activeIdleMaxMs !== null ? toSec(activeIdleMaxMs) : null,
  }
}

/** Parse a JSON maintenance lease stored in `_fleet_meta`; corrupt values read as unheld. */
function parseMaintenanceLease(raw: string | null): { owner: string; expiresAtMs: number } | null {
  if (!raw) return null
  try {
    const parsed = JSON.parse(raw) as { owner?: unknown; expires_at_ms?: unknown }
    if (
      parsed &&
      typeof parsed === "object" &&
      typeof parsed.owner === "string" &&
      parsed.owner.length > 0 &&
      typeof parsed.expires_at_ms === "number" &&
      Number.isFinite(parsed.expires_at_ms)
    ) {
      return { owner: parsed.owner, expiresAtMs: parsed.expires_at_ms }
    }
  } catch {
    // Corrupt lease metadata must never wedge background maintenance.
  }
  return null
}

/** Snapshot status is derived from box state first, then telemetry freshness. */
function snapshotStatus(box: BoxRow, latest: LoadSample | null, nowMs: number): SnapshotBox["status"] {
  if (box.state === "disabled") return "disabled"
  if (box.state === "draining") return "draining"
  const seenAt = box.last_seen_ms ?? latest?.at_ms ?? null
  if (seenAt === null) return "offline"
  return nowMs - seenAt > STALE_AFTER_MS ? "stale" : "online"
}

export class FleetDb {
  static open(dbPath?: string): FleetDb {
    return new FleetDb(dbPath ?? DEFAULT_DB_PATH)
  }

  readonly path: string
  private readonly db: Database
  /** Only used for nested savepoints; monotonic within this connection. */
  private savepointSeq = 0

  private constructor(databasePath: string) {
    this.path = databasePath
    const isMemory = databasePath === ":memory:" || databasePath.startsWith("file::memory:")
    const isUri = databasePath.startsWith("file:")

    if (!isMemory && !isUri) {
      mkdirSync(path.dirname(databasePath), { recursive: true, mode: 0o700 })
    }

    this.db = new Database(databasePath, { create: true })

    // Restrict the file to the owner; no-op on platforms without POSIX modes.
    if (!isMemory && !isUri) {
      try {
        chmodSync(databasePath, 0o600)
      } catch {
        /* best effort only */
      }
    }

    this.db.exec("PRAGMA journal_mode = WAL")
    this.db.exec("PRAGMA synchronous = NORMAL")
    this.db.exec("PRAGMA busy_timeout = 5000")
    this.db.exec("PRAGMA foreign_keys = ON")
    this.db.exec("PRAGMA temp_store = MEMORY")

    this.db.exec(SCHEMA_SQL)
    this.migrateSchema()
    this.sqlRun(
      "INSERT INTO _fleet_meta (key, value, updated_at_ms) VALUES ('schema_version', '1', 0) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
    )
  }

  /**
   * CREATE TABLE IF NOT EXISTS never widens a table an older build created, so
   * every later column is added here too. Both ALTERs are cheap and idempotent:
   * the column list is read first and the statement only runs when it is absent.
   */
  private migrateSchema(): void {
    if (!this.hasColumn("_fleet_box", "gc_enabled")) {
      this.sqlRun("ALTER TABLE _fleet_box ADD COLUMN gc_enabled INTEGER")
    }
    if (!this.hasColumn("_fleet_box", "home_dir")) {
      this.sqlRun("ALTER TABLE _fleet_box ADD COLUMN home_dir TEXT")
    }
    if (!this.hasColumn("_fleet_checkout", "last_used_at_ms")) {
      this.sqlRun("ALTER TABLE _fleet_checkout ADD COLUMN last_used_at_ms INTEGER")
    }
    if (!this.hasColumn("_fleet_box", "needs_clean")) {
      this.sqlRun("ALTER TABLE _fleet_box ADD COLUMN needs_clean INTEGER NOT NULL DEFAULT 0")
    }
    if (!this.hasColumn("_fleet_box", "dirty_reason")) {
      this.sqlRun("ALTER TABLE _fleet_box ADD COLUMN dirty_reason TEXT")
    }
    if (!this.hasColumn("_fleet_task", "last_output_size")) {
      this.sqlRun("ALTER TABLE _fleet_task ADD COLUMN last_output_size INTEGER")
    }
    if (!this.hasColumn("_fleet_task", "last_progress_at_ms")) {
      this.sqlRun("ALTER TABLE _fleet_task ADD COLUMN last_progress_at_ms INTEGER")
    }
    if (!this.hasColumn("_fleet_task", "hung_since_ms")) {
      this.sqlRun("ALTER TABLE _fleet_task ADD COLUMN hung_since_ms INTEGER")
    }
    if (!this.hasColumn("_fleet_task", "hung_reason")) {
      this.sqlRun("ALTER TABLE _fleet_task ADD COLUMN hung_reason TEXT")
    }
    // Legacy leases carry NULL here and fall back to DEFAULT_GRACE_SEC.
    if (!this.hasColumn("_fleet_task", "grace_sec")) {
      this.sqlRun("ALTER TABLE _fleet_task ADD COLUMN grace_sec INTEGER")
    }
    if (!this.hasColumn("_fleet_task", "has_run_shell")) {
      this.sqlRun("ALTER TABLE _fleet_task ADD COLUMN has_run_shell INTEGER NOT NULL DEFAULT 0")
    }
    // `_fleet_meta` predates `updated_at_ms`; add it to files an older build created.
    if (!this.hasColumn("_fleet_meta", "updated_at_ms")) {
      this.sqlRun("ALTER TABLE _fleet_meta ADD COLUMN updated_at_ms INTEGER NOT NULL DEFAULT 0")
    }
    if (!this.hasColumn("_fleet_task", "last_exit_code")) {
      this.sqlRun("ALTER TABLE _fleet_task ADD COLUMN last_exit_code INTEGER")
    }
    // At most one active exclusive task per box, enforced by the store itself
    // so a ranker bug cannot let two sessions own the same worker. A legacy
    // database may already hold overlapping rows; creation is best effort and
    // the ranker still refuses a second exclusive claim.
    try {
      this.sqlRun(
        `CREATE UNIQUE INDEX IF NOT EXISTS idx_fleet_one_excl_per_box
           ON _fleet_task(box_id)
         WHERE mode = 'exclusive' AND status IN ('claimed', 'running')`,
      )
    } catch {
      /* a pre-existing overlapping claim leaves the index absent */
    }
    // 1-minute load rollups are no longer written; drop any table an older
    // build left behind so the file does not keep dead history.
    this.sqlRun("DROP TABLE IF EXISTS _fleet_load_1m")
  }

  private hasColumn(table: string, column: string): boolean {
    // Table names here are internal constants, never caller input.
    const columns = this.sqlAll<{ name: string }>(`PRAGMA table_info(${table})`)
    return columns.some((info) => info.name === column)
  }

  close(): void {
    this.db.close()
  }

  // ------------------------------------------------------------------- meta

  /** One small persisted key/value, shared by every process on this database file. */
  getMeta(key: string): string | null {
    const row = this.sqlGet<{ value: string }>("SELECT value FROM _fleet_meta WHERE key = ?", key)
    return row?.value ?? null
  }

  setMeta(key: string, value: string, nowMs: number = Date.now()): void {
    this.sqlRun(
      "INSERT INTO _fleet_meta (key, value, updated_at_ms) VALUES (?, ?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at_ms = excluded.updated_at_ms",
      key,
      value,
      nowMs,
    )
  }

  /**
   * Atomically acquire or renew a short-lived maintenance lease in `_fleet_meta`
   * so overlapping broker generations or processes do not run the same
   * background prune or GC pass concurrently.
   */
  tryAcquireMaintenanceLease(
    key: string,
    owner: string,
    nowMs: number,
    ttlMs: number,
  ): { acquired: boolean; expiresAtMs: number } {
    const ttl = Number.isFinite(ttlMs) && ttlMs > 0 ? Math.floor(ttlMs) : 1
    return this.atomic(() => {
      const existing = parseMaintenanceLease(this.getMeta(key))
      if (existing && existing.owner !== owner && existing.expiresAtMs > nowMs) {
        return { acquired: false, expiresAtMs: existing.expiresAtMs }
      }
      const expiresAtMs = nowMs + ttl
      this.setMeta(key, JSON.stringify({ owner, expires_at_ms: expiresAtMs }), nowMs)
      return { acquired: true, expiresAtMs }
    })
  }

  /**
   * Record a maintenance job's last-success timestamp and release its lease in
   * one transaction, only while `owner` still holds the lease.
   */
  completeMaintenanceLease(
    leaseKey: string,
    owner: string,
    lastSuccessKey: string,
    completedAtMs: number,
  ): boolean {
    return this.atomic(() => {
      const existing = parseMaintenanceLease(this.getMeta(leaseKey))
      if (!existing || existing.owner !== owner) return false
      this.setMeta(lastSuccessKey, String(completedAtMs), completedAtMs)
      this.sqlRun("DELETE FROM _fleet_meta WHERE key = ?", leaseKey)
      return true
    })
  }

  /** Release a maintenance lease only while `owner` still holds it. */
  releaseMaintenanceLease(key: string, owner: string): boolean {
    return this.atomic(() => {
      const existing = parseMaintenanceLease(this.getMeta(key))
      if (!existing || existing.owner !== owner) return false
      this.sqlRun("DELETE FROM _fleet_meta WHERE key = ?", key)
      return true
    })
  }

  // ---------------------------------------------------------------- plumbing

  private sqlGet<T>(sql: string, ...params: SqlValue[]): T | null {
    const row = this.db.prepare(sql).get(...params) as T | null | undefined
    return row ?? null
  }

  private sqlAll<T>(sql: string, ...params: SqlValue[]): T[] {
    return this.db.prepare(sql).all(...params) as T[]
  }

  private sqlRun(sql: string, ...params: SqlValue[]): number {
    return this.db.prepare(sql).run(...params).changes
  }

  /**
   * Internal atomic wrapper: a savepoint when a caller already holds an
   * immediate transaction (boxes_pick ranks and claims in one), otherwise a
   * fresh BEGIN IMMEDIATE.
   */
  private atomic<T>(fn: () => T): T {
    if (this.db.inTransaction) {
      const name = `sp_${++this.savepointSeq}`
      this.db.exec(`SAVEPOINT ${name}`)
      try {
        const result = fn()
        this.db.exec(`RELEASE ${name}`)
        return result
      } catch (error) {
        this.db.exec(`ROLLBACK TO ${name}`)
        this.db.exec(`RELEASE ${name}`)
        throw error
      }
    }
    return this.withImmediateTransaction(fn)
  }

  /** Run `fn` in an IMMEDIATE transaction so reads and writes stay atomic. */
  withImmediateTransaction<T>(fn: () => T): T {
    this.db.exec("BEGIN IMMEDIATE")
    try {
      const result = fn()
      this.db.exec("COMMIT")
      return result
    } catch (error) {
      try {
        this.db.exec("ROLLBACK")
      } catch {
        /* transaction already gone */
      }
      throw error
    }
  }

  // -------------------------------------------------------------------- boxes

  registerBox(input: RegisterBoxInput, nowMs: number = Date.now()): BoxRow {
    const existing = this.getBox(input.key)

    // A box that ever was the master stays the master: re-registering it from
    // a discovery pass must not silently make it schedulable.
    const master =
      input.key === "local" ||
      input.transport === "local" ||
      input.is_master === true ||
      existing?.is_master === 1 ||
      existing?.role === "master"

    const is_master = master ? 1 : 0
    const role: BoxRole = master ? "master" : pick(input.role, existing?.role ?? "worker")
    const name = pick(input.name, existing?.name ?? input.key)
    const state: BoxState = pick(input.state, existing?.state ?? "active")
    const tags = pick(input.tags, existing?.tags ?? [])
    const scanRoots = pick(input.scan_roots, existing?.scan_roots ?? ["~/projects"])

    // Undefined fields keep whatever the probe last learned; explicit null clears.
    const machine_uid = pick(input.machine_uid, existing?.machine_uid ?? null)
    const address = pick(input.address, existing?.address ?? null)
    const os = pick(input.os, existing?.os ?? null)
    const arch = pick(input.arch, existing?.arch ?? null)
    const cores = pick(input.cores, existing?.cores ?? null)
    const ram_bytes = pick(input.ram_bytes, existing?.ram_bytes ?? null)
    const disk_bytes = pick(input.disk_bytes, existing?.disk_bytes ?? null)
    const max_slots = pick(input.max_slots, existing?.max_slots ?? null)
    const load_ceiling = pick(input.load_ceiling, existing?.load_ceiling ?? null)
    const notes = pick(input.notes, existing?.notes ?? null)

    // undefined keeps what was stored (NULL = auto on a new box); null clears
    // the override back to auto; booleans store the explicit 0/1 choice.
    const previousGc = existing?.gc_enabled ?? null
    const gc_enabled =
      input.gc_enabled === undefined ? previousGc : input.gc_enabled === null ? null : input.gc_enabled ? 1 : 0

    const created_at_ms = existing?.created_at_ms ?? nowMs

    this.sqlRun(
      `INSERT INTO _fleet_box (
         key, name, is_master, machine_uid, transport, address, role, state,
         os, arch, cores, ram_bytes, disk_bytes, max_slots, load_ceiling,
         tags_json, scan_roots_json, notes, gc_enabled, created_at_ms, updated_at_ms
       ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
       ON CONFLICT(key) DO UPDATE SET
         name = excluded.name,
         is_master = excluded.is_master,
         machine_uid = excluded.machine_uid,
         transport = excluded.transport,
         address = excluded.address,
         role = excluded.role,
         state = excluded.state,
         os = excluded.os,
         arch = excluded.arch,
         cores = excluded.cores,
         ram_bytes = excluded.ram_bytes,
         disk_bytes = excluded.disk_bytes,
         max_slots = excluded.max_slots,
         load_ceiling = excluded.load_ceiling,
         tags_json = excluded.tags_json,
         scan_roots_json = excluded.scan_roots_json,
         notes = excluded.notes,
         gc_enabled = excluded.gc_enabled,
         updated_at_ms = excluded.updated_at_ms`,
      input.key,
      name,
      is_master,
      machine_uid,
      input.transport,
      address,
      role,
      state,
      os,
      arch,
      cores,
      ram_bytes,
      disk_bytes,
      max_slots,
      load_ceiling,
      JSON.stringify(tags),
      JSON.stringify(scanRoots),
      notes,
      gc_enabled,
      created_at_ms,
      nowMs,
    )

    const box = this.getBox(input.key)
    if (!box) throw new Error(`registerBox failed for key ${input.key}`)
    return box
  }

  updateBoxDiscovery(
    key: string,
    patch: {
      name?: string
      os?: string | null
      arch?: string | null
      worker_version?: string | null
      connection_type?: string | null
      connection_path?: string | null
      connection_rtt_ms?: number | null
      last_error?: string | null
      machine_uid?: string | null
      boot_id?: string | null
      home_dir?: string | null
      cores?: number | null
      ram_bytes?: number | null
      disk_bytes?: number | null
      last_seen_ms?: number | null
      last_repo_scan_ms?: number | null
    },
    nowMs: number = Date.now(),
  ): void {
    const sets: string[] = []
    const params: SqlValue[] = []
    const put = (column: string, value: SqlValue | undefined): void => {
      if (value === undefined) return
      sets.push(`${column} = ?`)
      params.push(value)
    }

    put("name", patch.name)
    put("os", patch.os)
    put("arch", patch.arch)
    put("worker_version", patch.worker_version)
    put("connection_type", patch.connection_type)
    put("connection_path", patch.connection_path)
    put("connection_rtt_ms", patch.connection_rtt_ms)
    put("last_error", patch.last_error)
    put("machine_uid", patch.machine_uid)
    put("boot_id", patch.boot_id)
    put("home_dir", patch.home_dir)
    put("cores", patch.cores)
    put("ram_bytes", patch.ram_bytes)
    put("disk_bytes", patch.disk_bytes)
    put("last_seen_ms", patch.last_seen_ms)
    put("last_repo_scan_ms", patch.last_repo_scan_ms)

    if (sets.length === 0) return

    sets.push("updated_at_ms = ?")
    params.push(nowMs)
    params.push(key)
    this.sqlRun(`UPDATE _fleet_box SET ${sets.join(", ")} WHERE key = ?`, ...params)
  }

  setBoxState(key: string, state: BoxState, nowMs: number = Date.now()): BoxRow | null {
    this.sqlRun("UPDATE _fleet_box SET state = ?, updated_at_ms = ? WHERE key = ?", state, nowMs, key)
    return this.getBox(key)
  }

  /** The local master must remain registered, so it can never be removed. */
  removeBox(key: string): boolean {
    if (key === "local") return false
    return this.withImmediateTransaction(() => {
      const box = this.getBox(key)
      if (!box || isMasterBox(box)) return false
      const active = this.sqlGet<{ cnt: number }>(
        "SELECT COUNT(*) AS cnt FROM _fleet_task WHERE box_id = ? AND status IN ('claimed', 'running')",
        box.id,
      )
      if (active && active.cnt > 0) return false
      return this.sqlRun("DELETE FROM _fleet_box WHERE id = ?", box.id) > 0
    })
  }

  getBox(key: string): BoxRow | null {
    const raw = this.sqlGet<RawBox>("SELECT * FROM _fleet_box WHERE key = ?", key)
    return raw ? toBoxRow(raw) : null
  }

  getBoxById(id: number): BoxRow | null {
    const raw = this.sqlGet<RawBox>("SELECT * FROM _fleet_box WHERE id = ?", id)
    return raw ? toBoxRow(raw) : null
  }

  findBoxByMachineUid(uid: string): BoxRow | null {
    const raw = this.sqlGet<RawBox>("SELECT * FROM _fleet_box WHERE machine_uid = ? ORDER BY id LIMIT 1", uid)
    return raw ? toBoxRow(raw) : null
  }

  listBoxes(includeRetired: boolean = false): BoxRow[] {
    const sql = includeRetired
      ? "SELECT * FROM _fleet_box ORDER BY id ASC"
      : "SELECT * FROM _fleet_box WHERE state <> 'retired' ORDER BY id ASC"
    return this.sqlAll<RawBox>(sql).map(toBoxRow)
  }

  // --------------------------------------------------------------- telemetry

  insertLoadSample(sample: LoadSample): void {
    this.atomic(() => {
      this.sqlRun(
        `INSERT INTO _fleet_load_15s (
           box_id, at_ms, load1, load5, load15, cpu_pct,
           mem_used, mem_avail, mem_total, pressure, psi_some, psi_full,
           disk_free, disk_total, ext_claims
         ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
         ON CONFLICT(box_id, at_ms) DO UPDATE SET
           load1 = excluded.load1,
           load5 = excluded.load5,
           load15 = excluded.load15,
           cpu_pct = excluded.cpu_pct,
           mem_used = excluded.mem_used,
           mem_avail = excluded.mem_avail,
           mem_total = excluded.mem_total,
           pressure = excluded.pressure,
           psi_some = excluded.psi_some,
           psi_full = excluded.psi_full,
           disk_free = excluded.disk_free,
           disk_total = excluded.disk_total,
           ext_claims = excluded.ext_claims`,
        sample.box_id,
        sample.at_ms,
        sample.load1,
        sample.load5,
        sample.load15,
        sample.cpu_pct,
        sample.mem_used,
        sample.mem_avail,
        sample.mem_total,
        sample.pressure,
        sample.psi_some,
        sample.psi_full,
        sample.disk_free,
        sample.disk_total,
        sample.ext_claims,
      )

      // A fresh probe means the box is reachable again. Hardware totals are
      // cached on the box row for ranking without a telemetry lookup.
      this.sqlRun(
        `UPDATE _fleet_box SET
           last_seen_ms = ?,
           last_error = NULL,
           ram_bytes = COALESCE(?, ram_bytes),
           disk_bytes = COALESCE(?, disk_bytes),
           updated_at_ms = ?
         WHERE id = ?`,
        sample.at_ms,
        sample.mem_total,
        sample.disk_total,
        sample.at_ms,
        sample.box_id,
      )
    })
  }

  getLatestSample(boxId: number): LoadSample | null {
    return this.sqlGet<LoadSample>(
      "SELECT * FROM _fleet_load_15s WHERE box_id = ? ORDER BY at_ms DESC LIMIT 1",
      boxId,
    )
  }

  /** Newest `limit` samples returned oldest-first so charts can append. */
  getHistory(boxId: number, limit: number = SNAPSHOT_HISTORY_LIMIT): LoadSample[] {
    const bounded = Math.max(0, Math.floor(limit))
    return this.sqlAll<LoadSample>(
      `SELECT * FROM (
         SELECT * FROM _fleet_load_15s WHERE box_id = ? ORDER BY at_ms DESC LIMIT ?
       ) ORDER BY at_ms ASC`,
      boxId,
      bounded,
    )
  }

  /**
   * Deprecated: minute rollups were never read by the app and are no longer
   * stored, so this always reports nothing. Kept for existing schedulers.
   */
  getRollups(_boxId: number, _sinceMs: number): LoadRollup[] {
    return []
  }

  /** Deprecated no-op: raw 15s samples are the only load history kept. */
  rollup1m(_fromMs: number, _toMs: number): number {
    return 0
  }

  /**
   * Delete expired `_fleet_load_15s` rows via the `(box_id, at_ms)` clustered
   * primary key (skip-scanning distinct `box_id`s) so large backlogs neither
   * full-scan the table nor require a blocking startup index build.
   */
  private deleteExpiredLoadSamples(
    cutoffMs: number,
    maxRows: number | null,
  ): { deleted: number; hasMore: boolean } {
    let deleted = 0
    let remaining = maxRows === null ? Number.POSITIVE_INFINITY : maxRows
    let cursor: number | null = null
    let hasMore = false

    const nextBox = (after: number | null): { box_id: number; at_ms: number } | null =>
      after === null
        ? this.sqlGet<{ box_id: number; at_ms: number }>(
            "SELECT box_id, at_ms FROM _fleet_load_15s ORDER BY box_id ASC, at_ms ASC LIMIT 1",
          )
        : this.sqlGet<{ box_id: number; at_ms: number }>(
            "SELECT box_id, at_ms FROM _fleet_load_15s WHERE box_id > ? ORDER BY box_id ASC, at_ms ASC LIMIT 1",
            after,
          )

    while (remaining > 0) {
      const row = nextBox(cursor)
      if (!row) break
      cursor = row.box_id
      if (row.at_ms >= cutoffMs) continue

      if (maxRows === null) {
        deleted += this.sqlRun(
          "DELETE FROM _fleet_load_15s WHERE box_id = ? AND at_ms < ?",
          row.box_id,
          cutoffMs,
        )
        continue
      }

      // `(box_id, at_ms)` is unique, so deleting `<= edges[0].at_ms` removes
      // exactly `remaining` contiguous rows and `edges[1]` tells us if more
      // expired rows stay on this box without an extra query.
      const edges = this.sqlAll<{ at_ms: number }>(
        "SELECT at_ms FROM _fleet_load_15s WHERE box_id = ? AND at_ms < ? ORDER BY at_ms ASC LIMIT 2 OFFSET ?",
        row.box_id,
        cutoffMs,
        remaining - 1,
      )
      if (edges.length > 0) {
        const changes = this.sqlRun(
          "DELETE FROM _fleet_load_15s WHERE box_id = ? AND at_ms <= ?",
          row.box_id,
          edges[0].at_ms,
        )
        deleted += changes
        remaining -= changes
        if (edges.length > 1) {
          hasMore = true
          break
        }
      } else {
        const changes = this.sqlRun(
          "DELETE FROM _fleet_load_15s WHERE box_id = ? AND at_ms < ?",
          row.box_id,
          cutoffMs,
        )
        deleted += changes
        remaining -= changes
      }
    }

    if (!hasMore && maxRows !== null && remaining <= 0 && cursor !== null) {
      let probeCursor: number = cursor
      while (true) {
        const row = nextBox(probeCursor)
        if (!row) break
        probeCursor = row.box_id
        if (row.at_ms < cutoffMs) {
          hasMore = true
          break
        }
      }
    }

    return { deleted, hasMore }
  }

  /**
   * Delete at most `maxRows` expired telemetry, terminal task, and settled
   * queue-wait rows in one short transaction. Expired wait tickets and stale
   * fairness grants (already strictly row-capped) are pruned once `hasMore`
   * reaches `false`.
   */
  pruneTelemetryBatch(
    nowMs: number = Date.now(),
    maxRows: number = DEFAULT_PRUNE_BATCH_SIZE,
  ): { rawDeleted: number; rollupDeleted: number; tasksDeleted: number; queueWaitsDeleted: number; hasMore: boolean } {
    const budget = Number.isFinite(maxRows) ? Math.max(1, Math.floor(maxRows)) : DEFAULT_PRUNE_BATCH_SIZE
    return this.atomic(() => {
      const rawCutoff = nowMs - RAW_RETENTION_MS
      const taskCutoff = nowMs - TASK_RETENTION_MS
      let remaining = budget
      let hasMore = false

      const raw = this.deleteExpiredLoadSamples(rawCutoff, remaining)
      const rawDeleted = raw.deleted
      remaining -= rawDeleted
      if (raw.hasMore) hasMore = true

      let tasksDeleted = 0
      if (remaining > 0) {
        tasksDeleted = this.sqlRun(
          `DELETE FROM _fleet_task
           WHERE id IN (
             SELECT id FROM _fleet_task
             WHERE status IN ('done','failed','cancelled','expired')
               AND (ended_at_ms < ? OR (ended_at_ms IS NULL AND heartbeat_at_ms < ?))
             LIMIT ?
           )`,
          taskCutoff,
          taskCutoff,
          remaining,
        )
        remaining -= tasksDeleted
      }
      if (!hasMore && remaining <= 0) {
        const moreTask = this.sqlGet<{ one: number }>(
          `SELECT 1 AS one FROM _fleet_task
           WHERE status IN ('done','failed','cancelled','expired')
             AND (ended_at_ms < ? OR (ended_at_ms IS NULL AND heartbeat_at_ms < ?))
           LIMIT 1`,
          taskCutoff,
          taskCutoff,
        )
        if (moreTask) hasMore = true
      }

      let queueWaitsDeleted = 0
      if (remaining > 0) {
        queueWaitsDeleted = this.sqlRun(
          `DELETE FROM _fleet_queue_wait
           WHERE id IN (
             SELECT id FROM _fleet_queue_wait
             WHERE ended_at_ms < ?
             ORDER BY ended_at_ms ASC
             LIMIT ?
           )`,
          taskCutoff,
          remaining,
        )
        remaining -= queueWaitsDeleted
      }
      if (!hasMore && remaining <= 0) {
        const moreWait = this.sqlGet<{ one: number }>(
          "SELECT 1 AS one FROM _fleet_queue_wait WHERE ended_at_ms < ? LIMIT 1",
          taskCutoff,
        )
        if (moreWait) hasMore = true
      }

      if (!hasMore) {
        this.pruneExpiredWaits(nowMs)
        this.pruneWaitGrants(nowMs)
      }

      return { rawDeleted, rollupDeleted: 0, tasksDeleted, queueWaitsDeleted, hasMore }
    })
  }

  pruneTelemetry(nowMs: number = Date.now()): { rawDeleted: number; rollupDeleted: number; tasksDeleted: number } {
    return this.atomic(() => {
      const rawDeleted = this.deleteExpiredLoadSamples(nowMs - RAW_RETENTION_MS, null).deleted
      const rollupDeleted = 0
      const taskCutoff = nowMs - TASK_RETENTION_MS
      const tasksDeleted = this.sqlRun(
        `DELETE FROM _fleet_task
         WHERE status IN ('done','failed','cancelled','expired')
           AND (ended_at_ms < ? OR (ended_at_ms IS NULL AND heartbeat_at_ms < ?))`,
        taskCutoff,
        taskCutoff,
      )
      this.sqlRun("DELETE FROM _fleet_queue_wait WHERE ended_at_ms < ?", taskCutoff)
      this.pruneExpiredWaits(nowMs)
      this.pruneWaitGrants(nowMs)
      return { rawDeleted, rollupDeleted, tasksDeleted }
    })
  }

  // -------------------------------------------------------------- wait queue

  private nextWaitCounter(metaKey: "wait_seq" | "wait_grant_seq", tableMax: number, nowMs: number): number {
    const raw = this.getMeta(metaKey)
    const parsed = raw !== null ? Number.parseInt(raw, 10) : 0
    const stored = Number.isSafeInteger(parsed) && parsed > 0 ? parsed : 0
    const next = Math.max(stored, tableMax) + 1
    this.setMeta(metaKey, String(next), nowMs)
    return next
  }

  insertWait(input: {
    id: string
    claimKey: string | null
    sessionId: string | null
    size: BoxSize
    mode: TaskMode
    isLong: boolean
    boxKey: string | null
    title: string
    kind: string | null
    requestJson: string
    enqueuedAtMs: number
    deadlineMs: number
    ownerBroker: string
    blockedReason: string | null
  }): WaitRow {
    return this.atomic(() => {
      const maxRow = this.sqlGet<{ max_seq: number }>("SELECT COALESCE(MAX(seq), 0) AS max_seq FROM _fleet_wait")
      const seq = this.nextWaitCounter("wait_seq", maxRow?.max_seq ?? 0, input.enqueuedAtMs)
      this.sqlRun(
        `INSERT INTO _fleet_wait (
           id, seq, claim_key, session_id, size, mode, is_long, box_key,
           title, kind, request_json, enqueued_at_ms, deadline_ms,
           state, owner_broker, detached_at_ms, reconnect_until_ms,
           blocked_reason, updated_at_ms
         ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,'attached',?,NULL,NULL,?,?)`,
        input.id,
        seq,
        input.claimKey,
        input.sessionId,
        input.size,
        input.mode,
        input.isLong ? 1 : 0,
        input.boxKey,
        input.title,
        input.kind,
        input.requestJson,
        input.enqueuedAtMs,
        input.deadlineMs,
        input.ownerBroker,
        input.blockedReason,
        input.enqueuedAtMs,
      )
      const row = this.getWait(input.id)
      if (!row) throw new Error(`queued wait ${input.id} disappeared`)
      return row
    })
  }

  /** Re-attach a live caller to an existing ticket, preserving id, seq, and enqueued_at_ms. */
  attachWait(input: {
    id: string
    ownerBroker: string
    deadlineMs: number
    title: string
    kind: string | null
    requestJson: string
    blockedReason: string | null
    nowMs: number
  }): WaitRow | null {
    return this.atomic(() => {
      const changed = this.sqlRun(
        `UPDATE _fleet_wait SET
           state = 'attached',
           owner_broker = ?,
           detached_at_ms = NULL,
           reconnect_until_ms = NULL,
           deadline_ms = ?,
           title = ?,
           kind = ?,
           request_json = ?,
           blocked_reason = ?,
           updated_at_ms = ?
         WHERE id = ?`,
        input.ownerBroker,
        input.deadlineMs,
        input.title,
        input.kind,
        input.requestJson,
        input.blockedReason,
        input.nowMs,
        input.id,
      )
      return changed > 0 ? this.getWait(input.id) : null
    })
  }

  getWait(id: string): WaitRow | null {
    return this.sqlGet<WaitRow>("SELECT * FROM _fleet_wait WHERE id = ?", id)
  }

  getWaitByClaimKey(claimKey: string): WaitRow | null {
    return this.sqlGet<WaitRow>("SELECT * FROM _fleet_wait WHERE claim_key = ? LIMIT 1", claimKey)
  }

  listWaits(): WaitRow[] {
    return this.sqlAll<WaitRow>("SELECT * FROM _fleet_wait ORDER BY seq ASC")
  }

  setWaitBlockedReason(id: string, reason: string | null, nowMs: number): void {
    this.sqlRun("UPDATE _fleet_wait SET blocked_reason = ?, updated_at_ms = ? WHERE id = ?", reason, nowMs, id)
  }

  clearWaitClaimKey(id: string, nowMs: number): void {
    this.sqlRun("UPDATE _fleet_wait SET claim_key = NULL, updated_at_ms = ? WHERE id = ?", nowMs, id)
  }

  deleteWait(id: string): boolean {
    return this.sqlRun("DELETE FROM _fleet_wait WHERE id = ?", id) > 0
  }

  /** Delete a ticket only while this broker owns it (or optionally while still detached). */
  deleteWaitIfOwned(id: string, ownerBroker: string, allowDetached: boolean = false): boolean {
    if (allowDetached) {
      return (
        this.sqlRun(
          "DELETE FROM _fleet_wait WHERE id = ? AND ((state = 'attached' AND owner_broker = ?) OR state = 'detached')",
          id,
          ownerBroker,
        ) > 0
      )
    }
    return (
      this.sqlRun(
        "DELETE FROM _fleet_wait WHERE id = ? AND state = 'attached' AND owner_broker = ?",
        id,
        ownerBroker,
      ) > 0
    )
  }

  deleteWaitsMatching(selector: { id?: string; claim_key?: string; session_id?: string }): string[] {
    const where: string[] = []
    const params: SqlValue[] = []
    if (selector.id != null) {
      where.push("id = ?")
      params.push(selector.id)
    }
    if (selector.claim_key != null) {
      where.push("claim_key = ?")
      params.push(selector.claim_key)
    }
    if (selector.session_id != null) {
      where.push("session_id = ?")
      params.push(selector.session_id)
    }
    if (where.length === 0) return []
    return this.atomic(() => {
      const clause = where.join(" AND ")
      const rows = this.sqlAll<{ id: string }>(`SELECT id FROM _fleet_wait WHERE ${clause}`, ...params)
      if (rows.length === 0) return []
      this.sqlRun(`DELETE FROM _fleet_wait WHERE ${clause}`, ...params)
      return rows.map((row) => row.id)
    })
  }

  /**
   * Detach tickets owned by a stopping broker for a bounded reconnect window.
   * Already-detached rows are never extended. Returns surviving detached `id -> reconnect_until_ms`.
   */
  detachBrokerWaits(
    ownerBroker: string,
    nowMs: number,
    reconnectGraceMs: number,
    maxDetached: number = MAX_DETACHED_WAITS,
  ): Map<string, number> {
    const grace = Math.max(0, Math.floor(reconnectGraceMs))
    return this.atomic(() => {
      this.sqlRun(
        `UPDATE _fleet_wait SET
           state = 'detached',
           owner_broker = NULL,
           detached_at_ms = ?,
           reconnect_until_ms = MIN(deadline_ms, ?),
           updated_at_ms = ?
         WHERE state = 'attached' AND owner_broker = ?`,
        nowMs,
        nowMs + grace,
        nowMs,
        ownerBroker,
      )
      this.pruneExpiredWaits(nowMs, maxDetached)
      const rows = this.sqlAll<{ id: string; reconnect_until_ms: number }>(
        `SELECT id, COALESCE(reconnect_until_ms, deadline_ms) AS reconnect_until_ms
           FROM _fleet_wait
          WHERE state = 'detached' AND deadline_ms > ? AND COALESCE(reconnect_until_ms, deadline_ms) > ?`,
        nowMs,
        nowMs,
      )
      const surviving = new Map<string, number>()
      for (const row of rows) surviving.set(row.id, row.reconnect_until_ms)
      return surviving
    })
  }

  /**
   * On broker boot, detach any ticket left `attached` by a prior or crashed
   * broker (fencing the old broker out) without extending already-detached rows.
   */
  recoverOrphanedWaits(
    ownerBroker: string,
    nowMs: number,
    reconnectGraceMs: number,
    maxDetached: number = MAX_DETACHED_WAITS,
  ): { detached: number; pruned: number } {
    const grace = Math.max(0, Math.floor(reconnectGraceMs))
    return this.atomic(() => {
      const detached = this.sqlRun(
        `UPDATE _fleet_wait SET
           state = 'detached',
           owner_broker = NULL,
           detached_at_ms = ?,
           reconnect_until_ms = MIN(deadline_ms, ?),
           updated_at_ms = ?
         WHERE state = 'attached' AND (owner_broker IS NULL OR owner_broker != ?)`,
        nowMs,
        nowMs + grace,
        nowMs,
        ownerBroker,
      )
      const pruned = this.pruneExpiredWaits(nowMs, maxDetached)
      return { detached, pruned }
    })
  }

  /** Remove expired wait tickets and cap surviving detached rows (earliest seq kept). */
  pruneExpiredWaits(nowMs: number = Date.now(), maxDetached: number = MAX_DETACHED_WAITS): number {
    const cap = Math.max(0, Math.floor(maxDetached))
    return this.atomic(() => {
      const expired = this.sqlRun(
        `DELETE FROM _fleet_wait
          WHERE deadline_ms <= ?
             OR (state = 'detached' AND reconnect_until_ms IS NOT NULL AND reconnect_until_ms <= ?)`,
        nowMs,
        nowMs,
      )
      const overflow = this.sqlRun(
        `DELETE FROM _fleet_wait
          WHERE id IN (
            SELECT id FROM _fleet_wait
             WHERE state = 'detached'
             ORDER BY seq ASC
             LIMIT -1 OFFSET ?
          )`,
        cap,
      )
      return expired + overflow
    })
  }

  /** Remove only expired detached tickets so attached callers still settle with a timeout reason. */
  pruneExpiredDetachedWaits(nowMs: number = Date.now()): number {
    return this.sqlRun(
      `DELETE FROM _fleet_wait
        WHERE state = 'detached'
          AND (deadline_ms <= ? OR (reconnect_until_ms IS NOT NULL AND reconnect_until_ms <= ?))`,
      nowMs,
      nowMs,
    )
  }

  nextDetachedExpiryMs(): number | null {
    const row = this.sqlGet<{ next_ms: number | null }>(
      `SELECT MIN(MIN(deadline_ms, COALESCE(reconnect_until_ms, deadline_ms))) AS next_ms
         FROM _fleet_wait
        WHERE state = 'detached'`,
    )
    return row?.next_ms ?? null
  }

  /** Per-`(size, session)` last queued grant sequence, keyed by `size + "\0" + session_id`. */
  getWaitGrantMap(): Map<string, number> {
    const rows = this.sqlAll<{ size: BoxSize; session_id: string; grant_seq: number }>(
      "SELECT size, session_id, grant_seq FROM _fleet_wait_grant",
    )
    const map = new Map<string, number>()
    for (const row of rows) map.set(row.size + "\0" + row.session_id, row.grant_seq)
    return map
  }

  recordWaitGrant(
    size: BoxSize,
    sessionId: string | null,
    nowMs: number,
    maxRows: number = MAX_WAIT_GRANT_ROWS,
  ): number {
    const cap = Math.max(0, Math.floor(maxRows))
    return this.atomic(() => {
      const maxRow = this.sqlGet<{ max_seq: number }>(
        "SELECT COALESCE(MAX(grant_seq), 0) AS max_seq FROM _fleet_wait_grant",
      )
      const seq = this.nextWaitCounter("wait_grant_seq", maxRow?.max_seq ?? 0, nowMs)
      if (sessionId) {
        this.sqlRun(
          `INSERT INTO _fleet_wait_grant (size, session_id, grant_seq, updated_at_ms)
           VALUES (?, ?, ?, ?)
           ON CONFLICT(size, session_id) DO UPDATE SET
             grant_seq = excluded.grant_seq,
             updated_at_ms = excluded.updated_at_ms`,
          size,
          sessionId,
          seq,
          nowMs,
        )
        this.sqlRun(
          `DELETE FROM _fleet_wait_grant
            WHERE grant_seq <= COALESCE(
              (SELECT grant_seq FROM _fleet_wait_grant ORDER BY grant_seq DESC LIMIT 1 OFFSET ?),
              -1
            )`,
          cap,
        )
      }
      return seq
    })
  }

  /** Prune stale fairness grant history by age (keeping active waiters) and enforce a strict row cap. */
  pruneWaitGrants(nowMs: number = Date.now(), maxRows: number = MAX_WAIT_GRANT_ROWS): number {
    const cap = Math.max(0, Math.floor(maxRows))
    return this.atomic(() => {
      const stale = this.sqlRun(
        `DELETE FROM _fleet_wait_grant
          WHERE updated_at_ms < ?
            AND NOT EXISTS (
              SELECT 1 FROM _fleet_wait w
               WHERE w.size = _fleet_wait_grant.size
                 AND w.session_id = _fleet_wait_grant.session_id
            )`,
        nowMs - WAIT_GRANT_RETENTION_MS,
      )
      const overflow = this.sqlRun(
        `DELETE FROM _fleet_wait_grant
          WHERE grant_seq <= COALESCE(
            (SELECT grant_seq FROM _fleet_wait_grant ORDER BY grant_seq DESC LIMIT 1 OFFSET ?),
            -1
          )`,
        cap,
      )
      return stale + overflow
    })
  }

  // --------------------------------------------------------------- checkouts

  /**
   * Reconcile a box's checkout inventory in one transaction (Tier B is
   * authoritative for *which* paths exist). Rows are upserted rather than
   * deleted-and-reinserted so GC bookkeeping survives a refresh:
   *
   * - `owner_session` and `last_used_at_ms` are kept once learned.
   * - `skipPaths` lists worktrees whose GC is removing them right now. They are
   *   not re-inserted (or refreshed) here, so a scan racing the delete cannot
   *   resurrect a ghost row; whatever already exists is pruned as stale.
   */
  replaceBoxCheckouts(
    boxId: number,
    checkouts: readonly Omit<CheckoutRow, "box_id">[],
    scannedAtMs: number,
    skipPaths?: ReadonlySet<string>,
  ): void {
    this.atomic(() => {
      const kept = skipPaths === undefined ? [...checkouts] : checkouts.filter((entry) => !skipPaths.has(entry.path))
      const upsert = this.db.prepare(
        `INSERT INTO _fleet_checkout (
           box_id, path, common_git_dir, repo_slug, remote_url, branch, head_sha,
           dirty, dirty_count, is_worktree, owner_session, last_used_at_ms, checked_at_ms
         ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
         ON CONFLICT(box_id, path) DO UPDATE SET
           common_git_dir = excluded.common_git_dir,
           repo_slug = excluded.repo_slug,
           remote_url = excluded.remote_url,
           branch = excluded.branch,
           head_sha = excluded.head_sha,
           dirty = excluded.dirty,
           dirty_count = excluded.dirty_count,
           is_worktree = excluded.is_worktree,
           owner_session = COALESCE(_fleet_checkout.owner_session, excluded.owner_session),
           last_used_at_ms = COALESCE(_fleet_checkout.last_used_at_ms, excluded.last_used_at_ms),
           checked_at_ms = excluded.checked_at_ms`,
      )
      for (const checkout of kept) {
        upsert.run(
          boxId,
          checkout.path,
          checkout.common_git_dir,
          normalizeRepoSlug(checkout.repo_slug),
          checkout.remote_url,
          checkout.branch,
          checkout.head_sha,
          checkout.dirty ? 1 : 0,
          checkout.dirty_count,
          checkout.is_worktree ? 1 : 0,
          checkout.owner_session,
          checkout.last_used_at_ms ?? null,
          checkout.checked_at_ms,
        )
      }

      // Anything the scan no longer reports is gone from the disk.
      if (kept.length === 0) {
        this.sqlRun("DELETE FROM _fleet_checkout WHERE box_id = ?", boxId)
      } else {
        const placeholders = kept.map(() => "?").join(",")
        this.sqlRun(
          `DELETE FROM _fleet_checkout WHERE box_id = ? AND path NOT IN (${placeholders})`,
          boxId,
          ...kept.map((checkout) => checkout.path),
        )
      }

      this.sqlRun(
        "UPDATE _fleet_box SET last_repo_scan_ms = ?, updated_at_ms = ? WHERE id = ?",
        scannedAtMs,
        scannedAtMs,
        boxId,
      )
    })
  }

  upsertCheckout(row: CheckoutRow): void {
    this.sqlRun(
      `INSERT INTO _fleet_checkout (
         box_id, path, common_git_dir, repo_slug, remote_url, branch, head_sha,
         dirty, dirty_count, is_worktree, owner_session, last_used_at_ms, checked_at_ms
       ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
       ON CONFLICT(box_id, path) DO UPDATE SET
         common_git_dir = excluded.common_git_dir,
         repo_slug = excluded.repo_slug,
         remote_url = excluded.remote_url,
         branch = excluded.branch,
         head_sha = excluded.head_sha,
         dirty = excluded.dirty,
         dirty_count = excluded.dirty_count,
         is_worktree = excluded.is_worktree,
         owner_session = excluded.owner_session,
         last_used_at_ms = COALESCE(_fleet_checkout.last_used_at_ms, excluded.last_used_at_ms),
         checked_at_ms = excluded.checked_at_ms`,
      row.box_id,
      row.path,
      row.common_git_dir,
      normalizeRepoSlug(row.repo_slug),
      row.remote_url,
      row.branch,
      row.head_sha,
      row.dirty ? 1 : 0,
      row.dirty_count,
      row.is_worktree ? 1 : 0,
      row.owner_session,
      row.last_used_at_ms ?? null,
      row.checked_at_ms,
    )
  }

  listCheckouts(filter: { boxKey?: string; repo?: string } = {}): Array<CheckoutRow & { box_key: string; box_name: string }> {
    const where: string[] = []
    const params: SqlValue[] = []

    if (filter.boxKey !== undefined) {
      where.push("b.key = ?")
      params.push(filter.boxKey)
    }
    if (filter.repo !== undefined) {
      // Accept git URLs and slugs interchangeably.
      where.push("c.repo_slug = ?")
      params.push(normalizeRepoSlug(filter.repo))
    }

    const clause = where.length > 0 ? `WHERE ${where.join(" AND ")}` : ""
    return this.sqlAll<CheckoutRow & { box_key: string; box_name: string }>(
      `SELECT c.*, b.key AS box_key, b.name AS box_name
         FROM _fleet_checkout c
         JOIN _fleet_box b ON b.id = c.box_id
         ${clause}
         ORDER BY b.key ASC, c.path ASC`,
      ...params,
    ).map((row) => ({ ...toCheckoutRow(row), box_key: row.box_key, box_name: row.box_name }))
  }

  /** A change notification needs no history, checkout details or session titles. */
  changeCounts(): { boxes: number; active_tasks: number } {
    return this.sqlGet<{ boxes: number; active_tasks: number }>(
      `SELECT (SELECT count(*) FROM _fleet_box WHERE state <> 'retired') AS boxes,
              (SELECT count(*) FROM _fleet_task t JOIN _fleet_box b ON b.id = t.box_id
                WHERE b.state <> 'retired' AND t.status IN ('claimed','running')) AS active_tasks`,
    )!
  }
  /** Every box's checkouts in one pass, each list ordered by path. */
  private checkoutsByBox(): Map<number, CheckoutRow[]> {
    const rows = this.sqlAll<CheckoutRow>("SELECT * FROM _fleet_checkout ORDER BY box_id ASC, path ASC")
    const byBox = new Map<number, CheckoutRow[]>()
    for (const row of rows) {
      const checkout = toCheckoutRow(row)
      const list = byBox.get(checkout.box_id)
      if (list === undefined) byBox.set(checkout.box_id, [checkout])
      else list.push(checkout)
    }
    return byBox
  }

  /** Every box's live tasks (with their repos) in one pass. */
  private activeTasksByBox(): Map<number, TaskRow[]> {
    const taskRows = this.sqlAll<RawTask>(
      `SELECT t.*, b.key AS box_key
         FROM _fleet_task t
         JOIN _fleet_box b ON b.id = t.box_id
        WHERE t.status IN ('claimed','running')
        ORDER BY t.created_at_ms DESC, t.id DESC`,
    )
    const repoRows = this.sqlAll<TaskRepoRow>(
      `SELECT tr.*
         FROM _fleet_task_repo tr
         JOIN _fleet_task t ON t.id = tr.task_id
        WHERE t.status IN ('claimed','running')
        ORDER BY tr.task_id ASC, tr.repo_slug ASC`,
    )
    const reposByTask = new Map<string, TaskRepoRow[]>()
    for (const repo of repoRows) {
      const list = reposByTask.get(repo.task_id)
      if (list === undefined) reposByTask.set(repo.task_id, [repo])
      else list.push(repo)
    }

    const byBox = new Map<number, TaskRow[]>()
    for (const raw of taskRows) {
      const task: TaskRow = { ...raw, repos: reposByTask.get(raw.id) ?? [] }
      const list = byBox.get(task.box_id)
      if (list === undefined) byBox.set(task.box_id, [task])
      else list.push(task)
    }
    return byBox
  }

  listCandidates(): BoxCandidate[] {
    const checkouts = this.checkoutsByBox()
    const activeTasks = this.activeTasksByBox()
    return this.listBoxes().map((box) => ({
      box,
      latest: this.getLatestSample(box.id),
      checkouts: checkouts.get(box.id) ?? [],
      activeTasks: activeTasks.get(box.id) ?? [],
    }))
  }

  /** Drop a single inventory row (worktree GC removed it from the disk). */
  deleteCheckout(boxId: number, checkoutPath: string): void {
    this.sqlRun("DELETE FROM _fleet_checkout WHERE box_id = ? AND path = ?", boxId, checkoutPath)
  }

  /**
   * Paths this box currently holds a lock on. The join to `_fleet_task` scopes
   * it to the box: the same path on another worker is a different tree and must
   * not look locked here.
   */
  getActiveLockedPaths(boxId: number): Set<string> {
    const rows = this.sqlAll<{ checkout_path: string }>(
      `SELECT tr.checkout_path
         FROM _fleet_task_repo tr
         JOIN _fleet_task t ON t.id = tr.task_id
        WHERE t.box_id = ?
          AND t.status IN ('claimed','running')
          AND tr.active_lock = 1
          AND tr.checkout_path IS NOT NULL`,
      boxId,
    )
    return new Set(rows.map((row) => row.checkout_path))
  }

  /** Active task ids on this box (GC may not clean a tree a live task owns). */
  getActiveTaskIds(boxId: number): Set<string> {
    const rows = this.sqlAll<{ id: string }>(
      "SELECT id FROM _fleet_task WHERE box_id = ? AND status IN ('claimed','running')",
      boxId,
    )
    return new Set(rows.map((row) => row.id))
  }

  /**
   * Latest task metadata per checkout path on one box, for GC age/protection
   * decisions. Paths with no task history are absent from the map.
   */
  getLastTaskMetaForPaths(
    boxId: number,
  ): Map<string, { taskId: string; targetCommit: string | null; status: TaskStatus; endedAtMs: number | null }> {
    const rows = this.sqlAll<{
      checkout_path: string
      task_id: string
      target_commit: string | null
      status: TaskStatus
      ended_at_ms: number | null
    }>(
      `SELECT tr.checkout_path, t.id AS task_id, tr.target_commit, t.status, t.ended_at_ms
         FROM _fleet_task_repo tr
         JOIN _fleet_task t ON t.id = tr.task_id
        WHERE t.box_id = ? AND tr.checkout_path IS NOT NULL
        ORDER BY t.created_at_ms DESC, t.id DESC`,
      boxId,
    )
    const latest = new Map<
      string,
      { taskId: string; targetCommit: string | null; status: TaskStatus; endedAtMs: number | null }
    >()
    for (const row of rows) {
      if (latest.has(row.checkout_path)) continue
      latest.set(row.checkout_path, {
        taskId: row.task_id,
        targetCommit: row.target_commit,
        status: row.status,
        endedAtMs: row.ended_at_ms,
      })
    }
    return latest
  }

  // ------------------------------------------------------------------- tasks

  claimTask(input: {
    /** Caller-supplied id, so a worktree path can be computed before the claim. */
    id?: string
    boxId: number
    title: string
    kind?: string | null
    ownerSession?: string | null
    ownerAgent?: string | null
    shellId?: string | null
    mode?: TaskMode
    estRamBytes?: number
    estCores?: number
    /** Grace window between commands in seconds (default DEFAULT_GRACE_SEC). */
    graceSec?: number
    claimKey?: string | null
    repos?: readonly {
      repoSlug: string
      checkoutPath: string | null
      targetCommit: string | null
      targetBranch: string | null
      mode: TaskMode
    }[]
    nowMs?: number
  }): { task: TaskRow; existing: boolean } {
    const nowMs = input.nowMs ?? Date.now()
    const claimKey = input.claimKey ?? null

    return this.atomic(() => {
      // The trigger below is the hard invariant; checking here as well fails
      // with the shared helper's predicate before any row is written.
      const target = this.getBoxById(input.boxId)
      if (target === null) throw new Error(`box ${input.boxId} does not exist`)
      if (isMasterBox(target)) throw new Error(MASTER_TASK_ABORT)

      // Retries are common after transport hiccups: return the original claim,
      // but only while it is live AND on the same box. A finished key, or one
      // held by a different box, is a new claim: free it here, inside the
      // transaction, without touching the old task's status or locks.
      if (claimKey !== null) {
        const existing = this.getTaskByClaimKey(claimKey)
        if (existing) {
          const live = existing.status === "claimed" || existing.status === "running"
          if (live && existing.box_id === input.boxId) {
            return { task: existing, existing: true }
          }
          this.sqlRun("UPDATE _fleet_task SET claim_key = NULL WHERE id = ?", existing.id)
        }
      }

      const fenceRow = this.sqlGet<{ fence: number }>(
        "SELECT COALESCE(MAX(fence), 0) + 1 AS fence FROM _fleet_task WHERE box_id = ?",
        input.boxId,
      )
      const fence = fenceRow?.fence ?? 1
      const graceSec = input.graceSec ?? DEFAULT_GRACE_SEC
      const id = input.id ?? `tsk_${randomBytes(8).toString("hex")}`

      try {
        this.sqlRun(
          `INSERT INTO _fleet_task (
             id, claim_key, box_id, title, kind, owner_session, owner_agent, shell_id,
             mode, est_ram_bytes, est_cores, status, fence,
             created_at_ms, heartbeat_at_ms, lease_expires_at_ms,
             grace_sec, has_run_shell, last_exit_code,
             last_output_size, last_progress_at_ms, hung_since_ms, hung_reason
           ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
          id,
          claimKey,
          input.boxId,
          input.title,
          input.kind ?? null,
          input.ownerSession ?? null,
          input.ownerAgent ?? null,
          input.shellId ?? null,
          input.mode ?? "exclusive",
          input.estRamBytes ?? 0,
          input.estCores ?? 1,
          "claimed",
          fence,
          nowMs,
          nowMs,
          nowMs + graceSec * 1000,
          graceSec,
          0,
          null,
          0,
          nowMs,
          null,
          null,
        )
      } catch (error) {
        // A concurrent claim with the same key may have won between the check
        // and the insert; the unique index is the source of truth.
        if (claimKey !== null) {
          const existing = this.getTaskByClaimKey(claimKey)
          if (
            existing &&
            (existing.status === "claimed" || existing.status === "running") &&
            existing.box_id === input.boxId
          ) {
            return { task: existing, existing: true }
          }
        }
        throw error
      }

      for (const repo of input.repos ?? []) {
        this.sqlRun(
          `INSERT INTO _fleet_task_repo (
             task_id, repo_slug, checkout_path, target_commit, target_branch, mode, active_lock
           ) VALUES (?,?,?,?,?,?,1)
           ON CONFLICT(task_id, repo_slug) DO UPDATE SET
             checkout_path = excluded.checkout_path,
             target_commit = excluded.target_commit,
             target_branch = excluded.target_branch,
             mode = excluded.mode,
             active_lock = 1`,
          id,
          normalizeRepoSlug(repo.repoSlug),
          repo.checkoutPath,
          repo.targetCommit,
          repo.targetBranch,
          repo.mode,
        )

        // Mark the checkout as used so GC can tell a cold tree from a warm one.
        // COALESCE keeps the session already recorded for the checkout.
        if (repo.checkoutPath !== null) {
          this.sqlRun(
            "UPDATE _fleet_checkout SET last_used_at_ms = ?, owner_session = COALESCE(?, owner_session) WHERE box_id = ? AND path = ?",
            nowMs,
            input.ownerSession ?? null,
            input.boxId,
            repo.checkoutPath,
          )
        }
      }

      const task = this.getTask(id)
      if (!task) throw new Error(`claimed task ${id} disappeared`)
      return { task, existing: false }
    })
  }

  getTask(id: string): TaskRow | null {
    const raw = this.sqlGet<RawTask>(
      `SELECT t.*, b.key AS box_key
         FROM _fleet_task t
         JOIN _fleet_box b ON b.id = t.box_id
        WHERE t.id = ?`,
      id,
    )
    return raw ? this.toTaskRow(raw) : null
  }

  getTaskByClaimKey(claimKey: string): TaskRow | null {
    const raw = this.sqlGet<RawTask>(
      `SELECT t.*, b.key AS box_key
         FROM _fleet_task t
         JOIN _fleet_box b ON b.id = t.box_id
        WHERE t.claim_key = ?
        LIMIT 1`,
      claimKey,
    )
    return raw ? this.toTaskRow(raw) : null
  }

  listTasks(
    filter: { boxKey?: string; activeOnly?: boolean; session?: string; limit?: number } = {},
  ): TaskRow[] {
    const where: string[] = []
    const params: SqlValue[] = []

    if (filter.boxKey !== undefined) {
      where.push("b.key = ?")
      params.push(filter.boxKey)
    }
    if (filter.activeOnly === true) {
      where.push("t.status IN ('claimed','running')")
    }
    if (filter.session !== undefined) {
      where.push("t.owner_session = ?")
      params.push(filter.session)
    }

    const clause = where.length > 0 ? `WHERE ${where.join(" AND ")}` : ""
    let limitClause = ""
    if (filter.limit !== undefined && filter.limit > 0) {
      limitClause = "LIMIT ?"
      params.push(Math.floor(filter.limit))
    }

    const rows = this.sqlAll<RawTask>(
      `SELECT t.*, b.key AS box_key
         FROM _fleet_task t
         JOIN _fleet_box b ON b.id = t.box_id
         ${clause}
         ORDER BY t.created_at_ms DESC, t.id DESC
         ${limitClause}`,
      ...params,
    )
    return rows.map((row) => this.toTaskRow(row))
  }

  private toTaskRow(raw: RawTask): TaskRow {
    return {
      ...raw,
      // A legacy lease has no stored grace window; null means DEFAULT_GRACE_SEC.
      grace_sec: raw.grace_sec ?? null,
      has_run_shell: Number(raw.has_run_shell ?? 0),
      last_exit_code:
        raw.last_exit_code === null || raw.last_exit_code === undefined ? null : Number(raw.last_exit_code),
      repos: this.getTaskRepos(raw.id),
    }
  }

  private getTaskRepos(taskId: string): TaskRepoRow[] {
    return this.sqlAll<TaskRepoRow>(
      "SELECT * FROM _fleet_task_repo WHERE task_id = ? ORDER BY repo_slug ASC",
      taskId,
    )
  }

  /**
   * Bind the shell `boxes.run` started to the task it claimed. A task that is
   * no longer live is left untouched, so a late event cannot revive a lease.
   */
  bindShell(taskId: string, shellId: string, nowMs: number): TaskRow | null {
    const bound = this.sqlRun(
      `UPDATE _fleet_task SET
         shell_id = ?,
         status = 'running',
         has_run_shell = 1,
         heartbeat_at_ms = ?,
         last_progress_at_ms = ?,
         hung_since_ms = NULL,
         hung_reason = NULL
       WHERE id = ? AND status IN ('claimed','running')`,
      shellId,
      nowMs,
      nowMs,
      taskId,
    )
    if (bound === 0) return null
    return this.getTask(taskId)
  }

  /**
   * A shell started under its lease: fresh progress, and a full grace window
   * (the stored one, or the default for a legacy lease).
   */
  recordShellStart(taskId: string, nowMs: number): void {
    this.sqlRun(
      `UPDATE _fleet_task SET
         status = 'running',
         has_run_shell = 1,
         heartbeat_at_ms = ?,
         last_progress_at_ms = ?,
         hung_since_ms = NULL,
         hung_reason = NULL,
         lease_expires_at_ms = ? + COALESCE(grace_sec, ?) * 1000
       WHERE id = ? AND status IN ('claimed','running')`,
      nowMs,
      nowMs,
      nowMs,
      DEFAULT_GRACE_SEC,
      taskId,
    )
  }

  /** A shell finished: keep its exit code and start the inter-command grace window. */
  recordShellExit(taskId: string, exitCode: number | null, nowMs: number): void {
    this.sqlRun(
      `UPDATE _fleet_task SET
         heartbeat_at_ms = ?,
         last_exit_code = ?,
         lease_expires_at_ms = ? + COALESCE(grace_sec, ?) * 1000
       WHERE id = ? AND status IN ('claimed','running')`,
      nowMs,
      exitCode,
      nowMs,
      DEFAULT_GRACE_SEC,
      taskId,
    )
  }

  /**
   * Keep a live lease warm without touching progress marks or a hung flag: the
   * session is active (a command or remote file tool runs, or just finished).
   * Never mutates a terminal lease and never moves `heartbeat_at_ms` backwards
   * when an older async update arrives late.
   */
  recordActivity(taskId: string, nowMs: number): boolean {
    return (
      this.sqlRun(
        `UPDATE _fleet_task SET
           heartbeat_at_ms = ?,
           lease_expires_at_ms = ? + COALESCE(grace_sec, ?) * 1000
         WHERE id = ? AND status IN ('claimed','running') AND heartbeat_at_ms <= ?`,
        nowMs,
        nowMs,
        DEFAULT_GRACE_SEC,
        taskId,
        nowMs,
      ) > 0
    )
  }

  /** Return a row only to the caller that ended the lease and owns cleanup. */
  releaseTask(
    id: string,
    opts: { status?: "done" | "failed" | "cancelled" | "expired"; error?: string | null; nowMs?: number } = {},
  ): TaskRow | null {
    const nowMs = opts.nowMs ?? Date.now()

    return this.atomic(() => {
      const task = this.getTask(id)
      if (!task || (task.status !== "claimed" && task.status !== "running")) return null

      const status: TaskStatus = opts.status ?? "done"
      // Keep a manual pick's last activity timestamp so trailing idle time
      // (ended_at_ms - heartbeat_at_ms) stays visible for sizing, matching
      // expireTask. A bound boxes.run lease runs until its shell exits (0 grace).
      const heartbeatAtMs = task.shell_id === null ? task.heartbeat_at_ms : nowMs
      this.sqlRun(
        `UPDATE _fleet_task SET
           status = ?,
           ended_at_ms = ?,
           error = ?,
           heartbeat_at_ms = ?
         WHERE id = ?`,
        status,
        nowMs,
        opts.error === undefined ? task.error : opts.error,
        heartbeatAtMs,
        id,
      )
      // Free the repo locks so another box can claim the same checkout.
      this.sqlRun("UPDATE _fleet_task_repo SET active_lock = 0 WHERE task_id = ?", id)
      // The tree is still hot right after a task ends; GC age starts here.
      this.sqlRun(
        `UPDATE _fleet_checkout SET last_used_at_ms = ?
          WHERE box_id = ? AND path IN (
            SELECT checkout_path FROM _fleet_task_repo WHERE task_id = ? AND checkout_path IS NOT NULL
          )`,
        nowMs,
        task.box_id,
        id,
      )
      return this.getTask(id)
    })
  }

  releaseTasksByShell(
    shellId: string,
    status: "done" | "failed" | "cancelled",
    nowMs: number = Date.now(),
  ): TaskRow[] {
    // Selection and release share one transaction so a concurrent reaper cannot
    // release the same rows between them.
    return this.atomic(() => {
      const ids = this.sqlAll<{ id: string }>(
        "SELECT id FROM _fleet_task WHERE shell_id = ? AND status IN ('claimed','running')",
        shellId,
      )
      const released: TaskRow[] = []
      for (const row of ids) {
        const task = this.releaseTask(row.id, { status, nowMs })
        if (task) released.push(task)
      }
      return released
    })
  }

  /**
   * Expire one exact active task and flag its box for cleanup in the same
   * transaction, so a stale lease can never leave the worker looking usable.
   */
  expireTask(taskId: string, nowMs: number, error?: string): TaskRow | null {
    return this.atomic(() => {
      const task = this.getTask(taskId)
      if (!task) return null
      if (task.status !== "claimed" && task.status !== "running") return task

      this.sqlRun(
        `UPDATE _fleet_task SET
           status = 'expired',
           ended_at_ms = ?,
           error = COALESCE(?, error, 'lease expired')
         WHERE id = ? AND status IN ('claimed','running')`,
        nowMs,
        error ?? null,
        taskId,
      )
      this.sqlRun("UPDATE _fleet_task_repo SET active_lock = 0 WHERE task_id = ?", taskId)
      this.markBoxNeedsClean(task.box_id, `expired task ${taskId}`, nowMs)
      return this.getTask(taskId)
    })
  }

  /**
   * Expire only unbound tasks whose lease ran out. A task with a bound
   * `shell_id` may still be executing on the box, so the smart reaper checks
   * shell liveness first and expires it through `expireTask` when it is dead.
   */
  expireStaleTasks(nowMs: number = Date.now()): TaskRow[] {
    return this.atomic(() => {
      const ids = this.sqlAll<{ id: string; box_id: number }>(
        `SELECT id, box_id FROM _fleet_task
          WHERE status IN ('claimed','running')
            AND shell_id IS NULL
            AND lease_expires_at_ms <= ?`,
        nowMs,
      )
      if (ids.length === 0) return []

      for (const row of ids) {
        this.sqlRun(
          `UPDATE _fleet_task SET
             status = 'expired',
             ended_at_ms = ?,
             error = COALESCE(error, 'lease expired')
           WHERE id = ? AND status IN ('claimed','running')`,
          nowMs,
          row.id,
        )
        this.sqlRun("UPDATE _fleet_task_repo SET active_lock = 0 WHERE task_id = ?", row.id)
        this.markBoxNeedsClean(row.box_id, `expired task ${row.id}`, nowMs)
      }
      return ids.map((row) => this.getTask(row.id)).filter((task): task is TaskRow => task !== null)
    })
  }

  // ------------------------------------------------------------- clean state

  /** Flag a box as holding leftover work from an expired lease (excluded from pick). */
  markBoxNeedsClean(boxId: number, reason: string, nowMs: number = Date.now()): void {
    this.sqlRun(
      "UPDATE _fleet_box SET needs_clean = 1, dirty_reason = ?, updated_at_ms = ? WHERE id = ?",
      reason,
      nowMs,
      boxId,
    )
  }

  /** Clear the cleanup flag once the box has been swept. */
  clearBoxNeedsClean(boxId: number, nowMs: number = Date.now()): void {
    this.sqlRun(
      "UPDATE _fleet_box SET needs_clean = 0, dirty_reason = NULL, updated_at_ms = ? WHERE id = ?",
      nowMs,
      boxId,
    )
  }

  // --------------------------------------------------------- task liveness

  /**
   * Record fresh output from a bound shell: it is making progress, so the lease
   * is extended and any hung flag is cleared.
   */
  updateTaskProgress(taskId: string, outputSize: number, nowMs: number, extendGraceSec?: number): void {
    const ttlMs = (extendGraceSec ?? DEFAULT_GRACE_SEC) * 1000
    this.sqlRun(
      `UPDATE _fleet_task SET
         last_output_size = ?,
         last_progress_at_ms = ?,
         hung_since_ms = NULL,
         hung_reason = NULL,
         heartbeat_at_ms = ?,
         lease_expires_at_ms = MAX(lease_expires_at_ms, ?)
       WHERE id = ? AND status IN ('claimed','running')`,
      outputSize,
      nowMs,
      nowMs,
      nowMs + ttlMs,
      taskId,
    )
  }

  /**
   * Keep a busy but silent shell alive: bump the lease without touching
   * progress marks or clearing a hung flag (a CPU-bound shell may simply not
   * have printed anything yet).
   */
  renewTaskLease(taskId: string, nowMs: number, graceSec?: number): void {
    this.sqlRun(
      `UPDATE _fleet_task SET
         heartbeat_at_ms = ?,
         lease_expires_at_ms = MAX(lease_expires_at_ms, ? + COALESCE(?, grace_sec, ?) * 1000)
       WHERE id = ? AND status IN ('claimed','running')`,
      nowMs,
      nowMs,
      graceSec ?? null,
      DEFAULT_GRACE_SEC,
      taskId,
    )
  }

  /**
   * Flag a live task whose bound shell is still alive but stuck. The task stays
   * running and keeps its locks; only the cleanup reaper ends it.
   */
  setTaskHung(taskId: string, reason: string, nowMs: number): void {
    this.sqlRun(
      `UPDATE _fleet_task SET
         hung_since_ms = COALESCE(hung_since_ms, ?),
         hung_reason = ?
       WHERE id = ? AND status IN ('claimed','running')`,
      nowMs,
      reason,
      taskId,
    )
  }

  // ------------------------------------------------------------ sizing stats

  /** Record one settled wait-queue entry for fleet sizing visibility. */
  recordQueueWait(input: {
    size: BoxSize
    pinned?: boolean
    outcome: QueueWaitOutcome
    enqueuedAtMs: number
    endedAtMs: number
    waitedMs: number
  }): void {
    this.sqlRun(
      `INSERT INTO _fleet_queue_wait (
         size, pinned, outcome, enqueued_at_ms, ended_at_ms, waited_ms
       ) VALUES (?,?,?,?,?,?)`,
      input.size,
      input.pinned ? 1 : 0,
      input.outcome,
      Math.round(input.enqueuedAtMs),
      Math.round(input.endedAtMs),
      Math.max(0, Math.round(input.waitedMs)),
    )
  }

  /**
   * Summarize queue wait times and claim/trailing-idle durations over a recent
   * window (overall and split by `small` / `large`) for fleet sizing.
   */
  getSizingStats(opts: {
    nowMs?: number
    windowMs?: number
    waitQueue?: readonly Pick<WaitQueueEntry, "size" | "waited_ms">[]
    activeShellTaskIds?: ReadonlySet<string>
    sizeByBoxId?: ReadonlyMap<number, BoxSize>
  } = {}): FleetSizingStats {
    const nowMs = opts.nowMs ?? Date.now()
    const rawWindow = opts.windowMs
    const windowMs =
      typeof rawWindow === "number" && Number.isFinite(rawWindow)
        ? Math.max(0, Math.min(TASK_RETENTION_MS, Math.floor(rawWindow)))
        : DEFAULT_STATS_WINDOW_MS
    const sinceMs = nowMs - windowMs
    const waitQueue = opts.waitQueue ?? []
    const activeShellTaskIds = opts.activeShellTaskIds ?? new Set<string>()
    const sizeByBoxId = opts.sizeByBoxId

    const waits: RawQueueWait[] =
      windowMs > 0
        ? this.sqlAll<RawQueueWait>(
            `SELECT size, pinned, outcome, waited_ms
               FROM _fleet_queue_wait
              WHERE ended_at_ms >= ? AND ended_at_ms <= ?`,
            sinceMs,
            nowMs,
          )
        : []

    const tasks: RawTaskSizing[] =
      windowMs > 0
        ? this.sqlAll<RawTaskSizing>(
            `SELECT t.id, t.box_id, t.shell_id, t.mode, t.status,
                    t.created_at_ms, t.heartbeat_at_ms, t.ended_at_ms,
                    t.grace_sec, t.has_run_shell,
                    b.cores, b.ram_bytes
               FROM _fleet_task t
               JOIN _fleet_box b ON b.id = t.box_id
              WHERE t.status IN ('claimed','running')
                 OR (t.ended_at_ms IS NOT NULL AND t.ended_at_ms >= ? AND t.ended_at_ms <= ?)`,
            sinceMs,
            nowMs,
          )
        : this.sqlAll<RawTaskSizing>(
            `SELECT t.id, t.box_id, t.shell_id, t.mode, t.status,
                    t.created_at_ms, t.heartbeat_at_ms, t.ended_at_ms,
                    t.grace_sec, t.has_run_shell,
                    b.cores, b.ram_bytes
               FROM _fleet_task t
               JOIN _fleet_box b ON b.id = t.box_id
              WHERE t.status IN ('claimed','running')`,
          )

    const waitsBySize: Record<BoxSize, RawQueueWait[]> = { small: [], large: [] }
    for (const row of waits) waitsBySize[row.size === "large" ? "large" : "small"].push(row)

    const liveBySize: Record<BoxSize, Array<Pick<WaitQueueEntry, "size" | "waited_ms">>> = { small: [], large: [] }
    for (const waiter of waitQueue) liveBySize[waiter.size === "large" ? "large" : "small"].push(waiter)

    const tasksBySize: Record<BoxSize, RawTaskSizing[]> = { small: [], large: [] }
    const activeExclBoxIds = new Set<number>()
    for (const row of tasks) {
      const size = sizeByBoxId?.get(row.box_id) ?? classifyBoxSize(row.cores, row.ram_bytes)
      tasksBySize[size].push(row)
      if ((row.status === "claimed" || row.status === "running") && row.mode === "exclusive") {
        activeExclBoxIds.add(row.box_id)
      }
    }

    const workerCounts: Record<BoxSize, { workers: number; online_workers: number; free_workers: number }> = {
      small: { workers: 0, online_workers: 0, free_workers: 0 },
      large: { workers: 0, online_workers: 0, free_workers: 0 },
    }
    for (const box of this.listBoxes()) {
      if (isMasterBox(box) || box.role !== "worker" || box.state !== "active") continue
      const size = sizeByBoxId?.get(box.id) ?? classifyBoxSize(box.cores, box.ram_bytes)
      const bucket = workerCounts[size]
      bucket.workers += 1
      if (box.last_seen_ms !== null && nowMs - box.last_seen_ms <= STALE_AFTER_MS) {
        bucket.online_workers += 1
        if (box.needs_clean === 0 && !activeExclBoxIds.has(box.id)) {
          bucket.free_workers += 1
        }
      }
    }

    return {
      window_ms: windowMs,
      queue: summarizeQueueWaits(waits, waitQueue),
      claims: summarizeClaims(tasks, nowMs, sinceMs, activeShellTaskIds),
      by_size: {
        small: {
          ...workerCounts.small,
          queue: summarizeQueueWaits(waitsBySize.small, liveBySize.small),
          claims: summarizeClaims(tasksBySize.small, nowMs, sinceMs, activeShellTaskIds),
        },
        large: {
          ...workerCounts.large,
          queue: summarizeQueueWaits(waitsBySize.large, liveBySize.large),
          claims: summarizeClaims(tasksBySize.large, nowMs, sinceMs, activeShellTaskIds),
        },
      },
    }
  }

  // ---------------------------------------------------------------- snapshot

  getSnapshot(meta: Parameters<FleetDb["snapshotWithCandidates"]>[0]): FleetSnapshot {
    return this.snapshotWithCandidates(meta).snapshot
  }

  snapshotWithCandidates(meta: {
    serverHostname: string
    polling: boolean
    lastPollAtMs: number | null
    intervalMs?: number
    historyLimit?: number
    nowMs?: number
  }): { snapshot: FleetSnapshot; candidates: BoxCandidate[] } {
    const nowMs = meta.nowMs ?? Date.now()
    const historyLimit = meta.historyLimit ?? SNAPSHOT_HISTORY_LIMIT

    // A reverse primary-key seek per worker bounds reads even before retention catches up.
    const candidates: BoxCandidate[] = []
    const checkouts = this.checkoutsByBox()
    const activeTasks = this.activeTasksByBox()

    const boxes: SnapshotBox[] = this.listBoxes().map((box) => {
      const history = historyLimit > 0 ? this.getHistory(box.id, historyLimit) : []
      const latest = history.at(-1) ?? this.getLatestSample(box.id)
      candidates.push({ box, latest, checkouts: checkouts.get(box.id) ?? [], activeTasks: activeTasks.get(box.id) ?? [] })
      return {
        id: box.id,
        key: box.key,
        name: box.name,
        is_master: box.is_master === 1,
        transport: box.transport,
        role: box.role,
        state: box.state,
        status: snapshotStatus(box, latest, nowMs),
        os: box.os,
        arch: box.arch,
        cores: box.cores,
        ram_bytes: box.ram_bytes,
        max_slots: box.max_slots ?? defaultSlots(box.cores),
        tags: box.tags,
        worker_version: box.worker_version,
        connection: box.connection_type
          ? {
              type: box.connection_type,
              path: box.connection_path,
              rtt_ms: box.connection_rtt_ms,
            }
          : null,
        last_seen_ms: box.last_seen_ms,
        last_repo_scan_ms: box.last_repo_scan_ms,
        last_error: box.last_error,
        needs_clean: box.needs_clean === 1,
        dirty_reason: box.dirty_reason,
        latest,
        history,
        active_tasks: activeTasks.get(box.id) ?? [],
        checkouts: checkouts.get(box.id) ?? [],
      }
    })

    const snapshot = {
      generated_at_ms: nowMs,
      server_hostname: meta.serverHostname,
      db_path: this.path,
      polling: meta.polling,
      last_poll_at_ms: meta.lastPollAtMs,
      interval_ms: meta.intervalMs ?? TIER_A_INTERVAL_MS,
      boxes,
    }
    return { snapshot, candidates }
  }
}
