import { Database } from "bun:sqlite"
import { afterEach, describe, expect, test } from "bun:test"
import { mkdtempSync, rmSync } from "node:fs"
import { tmpdir } from "node:os"
import path from "node:path"

import { DEFAULT_PRUNE_BATCH_SIZE, FleetDb } from "./db.ts"
import { createBroker } from "./poller.ts"
import type { FleetBroker } from "./poller.ts"
import type { BoxTransportRunner, PairedMachineInfo } from "./transport.ts"
import {
  GC_INTERVAL_MS,
  GC_TTL_MS,
  PRUNE_INTERVAL_MS,
  RAW_RETENTION_MS,
  TASK_RETENTION_MS,
  WAIT_GRANT_RETENTION_MS,
} from "./types.ts"
import type { BoxRow, LoadSample } from "./types.ts"

const BASE = 1_800_000_000_000
const MISSING_BOXES_FILE = path.join(tmpdir(), "opencode-boxes-retention-nonexistent.json")

const openBrokers: FleetBroker[] = []
const openDbs: FleetDb[] = []
const tempDirs: string[] = []

function makeTempDbPath(): string {
  const dir = mkdtempSync(path.join(tmpdir(), "boxes-retention-"))
  tempDirs.push(dir)
  return path.join(dir, "fleet.db")
}

function openDb(dbPath = ":memory:"): FleetDb {
  const db = FleetDb.open(dbPath)
  openDbs.push(db)
  return db
}

function trackBroker(broker: FleetBroker): FleetBroker {
  openBrokers.push(broker)
  return broker
}

afterEach(() => {
  while (openBrokers.length > 0) {
    try {
      openBrokers.pop()?.stop()
    } catch {
      /* already stopped */
    }
  }
  while (openDbs.length > 0) {
    try {
      openDbs.pop()?.close()
    } catch {
      /* already closed */
    }
  }
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop()
    if (dir) rmSync(dir, { recursive: true, force: true })
  }
})

function sample(boxId: number, atMs: number): LoadSample {
  return {
    box_id: boxId,
    at_ms: atMs,
    load1: 0.5,
    load5: 0.4,
    load15: 0.3,
    cpu_pct: 10,
    mem_used: 4_000_000_000,
    mem_avail: 12_000_000_000,
    mem_total: 16_000_000_000,
    pressure: "normal",
    psi_some: 0,
    psi_full: 0,
    disk_free: 200_000_000_000,
    disk_total: 400_000_000_000,
    ext_claims: 0,
  }
}

function tierAOutput(key: string, os: "Linux" | "Darwin" = "Linux"): string {
  return [
    `os=${os}`,
    os === "Darwin" ? "arch=arm64" : "arch=x86_64",
    "cores=8",
    "load1=0.2",
    "load5=0.2",
    "load15=0.1",
    "cpu_active=100",
    "cpu_total=2000",
    "mem_total=17179869184",
    "mem_avail=12884901888",
    "mem_used=4294967296",
    "psi_some=0.0",
    "psi_full=0.0",
    `boot_id=boot-${key}`,
    `machine_uid=uid-${key}`,
    "disk_total=400000000000",
    "disk_free=250000000000",
    "ext_claims=0",
  ].join("\n")
}

type ScriptKind = "tierA" | "tierB" | "gcList" | "gcRemove" | "idleSweep"

function classifyScript(script: string): ScriptKind {
  if (script.includes("SWEEP=ok")) return "idleSweep"
  if (script.includes("DISK_AFTER")) return "gcRemove"
  if (script.includes("WT_ROOT")) return "gcList"
  if (script.includes("emit_repo")) return "tierB"
  return "tierA"
}

function makeFakeTransport(opts: {
  paired?: PairedMachineInfo[]
  osByKey?: Record<string, "Linux" | "Darwin">
  onRun?: (box: BoxRow, kind: ScriptKind, script: string) => Promise<string> | string | undefined
  onListPaired?: () => Promise<PairedMachineInfo[]>
} = {}) {
  const calls: Array<{ boxKey: string; kind: ScriptKind; script: string }> = []
  const transport: BoxTransportRunner = {
    async getServerInfo() {
      return { hostname: "fleet-master" }
    },
    async listPairedMachines() {
      if (opts.onListPaired) return opts.onListPaired()
      return opts.paired ?? []
    },
    async runOnBox(box, script) {
      const kind = classifyScript(script)
      calls.push({ boxKey: box.key, kind, script })
      if (opts.onRun) {
        const custom = await opts.onRun(box, kind, script)
        if (custom !== undefined) return custom
      }
      if (kind === "tierB") return ""
      if (kind === "gcList") return "DISK\t250000000000\nWT_ROOT\t/home/me/projects/zz_worktrees\n"
      if (kind === "gcRemove") return "DISK_BEFORE\t250000000000\nDISK_AFTER\t250000000000\n"
      if (kind === "idleSweep") return "SWEEP=ok\n"
      return tierAOutput(box.key, opts.osByKey?.[box.key] ?? "Linux")
    },
  }
  return { transport, calls }
}

async function waitUntil(predicate: () => boolean, timeoutMs = 4_000, stepMs = 5): Promise<void> {
  const deadline = performance.now() + timeoutMs
  while (!predicate()) {
    if (performance.now() >= deadline) {
      throw new Error(`waitUntil timed out after ${timeoutMs}ms`)
    }
    await Bun.sleep(stepMs)
  }
}

function deferred<T = void>() {
  let resolve!: (value: T | PromiseLike<T>) => void
  let reject!: (reason?: unknown) => void
  const promise = new Promise<T>((res, rej) => {
    resolve = res
    reject = rej
  })
  return { promise, resolve, reject }
}

function seedLoadSamples(dbPath: string, boxIds: number[], totalRows: number, nowMs: number): {
  total: number
  expectedRetained: number
  expectedExpired: number
} {
  const raw = new Database(dbPath)
  raw.exec("PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL; PRAGMA busy_timeout = 5000;")
  const cutoff = nowMs - RAW_RETENTION_MS
  const insert = raw.prepare(
    `INSERT INTO _fleet_load_15s (
       box_id, at_ms, load1, load5, load15, cpu_pct,
       mem_used, mem_avail, mem_total, pressure, psi_some, psi_full,
       disk_free, disk_total, ext_claims
     ) VALUES (?, ?, 1.0, 0.8, 0.6, 20.0, 4000000000, 12000000000, 16000000000, 'normal', 0.0, 0.0, 50000000000, 100000000000, 0)`,
  )
  const basePerBox = Math.floor(totalRows / boxIds.length)
  const remainder = totalRows % boxIds.length
  let total = 0
  let expectedRetained = 0
  let expectedExpired = 0
  raw.exec("BEGIN")
  for (let b = 0; b < boxIds.length; b++) {
    const count = basePerBox + (b < remainder ? 1 : 0)
    const boxId = boxIds[b]
    for (let i = 0; i < count; i++) {
      // Oldest first, ending 15s before nowMs so a fresh probe at nowMs never collides.
      const atMs = nowMs - (count - i) * 15_000
      insert.run(boxId, atMs)
      total += 1
      if (atMs < cutoff) expectedExpired += 1
      else expectedRetained += 1
    }
  }
  raw.exec("COMMIT")
  raw.close()
  return { total, expectedRetained, expectedExpired }
}

function countRows(dbPath: string, table: string): number {
  const raw = new Database(dbPath, { readonly: true })
  try {
    return (raw.query(`SELECT COUNT(*) AS c FROM ${table}`).get() as { c: number }).c
  } finally {
    raw.close()
  }
}

describe("maintenance leases in FleetDb", () => {
  test("acquire, renew, cross-connection exclusion, expiry takeover, owner-fenced release/complete, and corrupt recovery", () => {
    const dbPath = makeTempDbPath()
    const db1 = openDb(dbPath)
    const db2 = openDb(dbPath)

    expect(db1.tryAcquireMaintenanceLease("prune_lease", "owner-1", BASE, 60_000)).toEqual({
      acquired: true,
      expiresAtMs: BASE + 60_000,
    })

    // Another connection cannot steal an active lease.
    expect(db2.tryAcquireMaintenanceLease("prune_lease", "owner-2", BASE + 10_000, 60_000)).toEqual({
      acquired: false,
      expiresAtMs: BASE + 60_000,
    })

    // Same owner can renew.
    expect(db1.tryAcquireMaintenanceLease("prune_lease", "owner-1", BASE + 30_000, 60_000)).toEqual({
      acquired: true,
      expiresAtMs: BASE + 90_000,
    })

    // Non-owner cannot release or complete.
    expect(db2.releaseMaintenanceLease("prune_lease", "owner-2")).toBe(false)
    expect(db2.completeMaintenanceLease("prune_lease", "owner-2", "last_prune_at_ms", BASE + 35_000)).toBe(false)
    expect(db1.getMeta("last_prune_at_ms")).toBeNull()

    // Once expired, owner-2 takes over; stale owner-1 can no longer release or complete it.
    expect(db2.tryAcquireMaintenanceLease("prune_lease", "owner-2", BASE + 90_000, 60_000)).toEqual({
      acquired: true,
      expiresAtMs: BASE + 150_000,
    })
    expect(db1.releaseMaintenanceLease("prune_lease", "owner-1")).toBe(false)
    expect(db1.completeMaintenanceLease("prune_lease", "owner-1", "last_prune_at_ms", BASE + 91_000)).toBe(false)
    expect(db2.getMeta("last_prune_at_ms")).toBeNull()

    // Active owner completes atomically: writes timestamp and deletes lease.
    expect(db2.completeMaintenanceLease("prune_lease", "owner-2", "last_prune_at_ms", BASE + 95_000)).toBe(true)
    expect(db1.getMeta("last_prune_at_ms")).toBe(String(BASE + 95_000))
    expect(db1.getMeta("prune_lease")).toBeNull()

    // Completing an absent lease returns false.
    expect(db2.completeMaintenanceLease("prune_lease", "owner-2", "last_prune_at_ms", BASE + 99_000)).toBe(false)
    expect(db1.getMeta("last_prune_at_ms")).toBe(String(BASE + 95_000))

    // Corrupt lease metadata never wedges maintenance.
    db1.setMeta("prune_lease", "{not-json", BASE + 100_000)
    expect(db2.tryAcquireMaintenanceLease("prune_lease", "owner-3", BASE + 100_000, 1_000)).toEqual({
      acquired: true,
      expiresAtMs: BASE + 101_000,
    })
    expect(db2.releaseMaintenanceLease("prune_lease", "owner-3")).toBe(true)
    expect(db1.getMeta("prune_lease")).toBeNull()
  })
})

describe("FleetDb.pruneTelemetryBatch", () => {
  test("enforces shared row budget across boxes, terminal tasks, and queue waits with exact hasMore boundaries", () => {
    const dbPath = makeTempDbPath()
    const db = openDb(dbPath)
    const b1 = db.registerBox({ key: "w1", name: "w1", transport: "ssh" }, BASE)
    const b2 = db.registerBox({ key: "w2", name: "w2", transport: "ssh" }, BASE)

    const rawCutoff = BASE - RAW_RETENTION_MS
    const taskCutoff = BASE - TASK_RETENTION_MS

    // 3 expired samples on b1, 2 expired on b2, plus exact-cutoff and newer retained rows.
    for (let i = 1; i <= 3; i++) db.insertLoadSample(sample(b1.id, rawCutoff - i * 1_000))
    for (let i = 1; i <= 2; i++) db.insertLoadSample(sample(b2.id, rawCutoff - i * 1_000))
    db.insertLoadSample(sample(b1.id, rawCutoff))
    db.insertLoadSample(sample(b2.id, BASE - 1_000))

    // 2 expired terminal tasks (one with ended_at_ms = NULL falling back to heartbeat_at_ms), 1 recent, 1 live.
    const t1 = db.claimTask({ boxId: b1.id, title: "old-1", nowMs: taskCutoff - 5_000 })
    db.releaseTask(t1.task.id, { status: "done", nowMs: taskCutoff - 5_000 })
    const t2 = db.claimTask({ boxId: b1.id, title: "old-null-ended", nowMs: taskCutoff - 4_000 })
    db.releaseTask(t2.task.id, { status: "failed", nowMs: taskCutoff - 4_000 })
    const raw = new Database(dbPath)
    raw.prepare("UPDATE _fleet_task SET ended_at_ms = NULL, heartbeat_at_ms = ? WHERE id = ?").run(
      taskCutoff - 4_000,
      t2.task.id,
    )
    // Also insert an orphaned sample (box_id 999) with foreign_keys off to confirm skip-scan catches it.
    raw.exec("PRAGMA foreign_keys = OFF")
    raw
      .prepare("INSERT INTO _fleet_load_15s (box_id, at_ms, ext_claims) VALUES (999, ?, 0)")
      .run(rawCutoff - 9_000)
    raw.close()

    const tRecent = db.claimTask({ boxId: b1.id, title: "recent", nowMs: BASE - 1_000 })
    db.releaseTask(tRecent.task.id, { status: "done", nowMs: BASE - 1_000 })
    const tLive = db.claimTask({ boxId: b1.id, title: "live", nowMs: taskCutoff - 10_000 })

    // 2 expired queue waits + 1 recent.
    db.recordQueueWait({
      size: "small",
      pinned: false,
      outcome: "granted",
      enqueuedAtMs: taskCutoff - 9_000,
      endedAtMs: taskCutoff - 8_000,
      waitedMs: 1_000,
    })
    db.recordQueueWait({
      size: "large",
      pinned: true,
      outcome: "timeout",
      enqueuedAtMs: taskCutoff - 7_000,
      endedAtMs: taskCutoff - 6_000,
      waitedMs: 1_000,
    })
    db.recordQueueWait({
      size: "small",
      pinned: false,
      outcome: "granted",
      enqueuedAtMs: BASE - 2_000,
      endedAtMs: BASE - 1_000,
      waitedMs: 1_000,
    })

    // Stale wait grant + active waiter's old grant + expired wait ticket.
    const oldGrantAt = BASE - WAIT_GRANT_RETENTION_MS - 10_000
    db.recordWaitGrant("small", "ses_stale", oldGrantAt)
    db.recordWaitGrant("small", "ses_waiting", oldGrantAt)
    db.insertWait({
      id: "wait_live",
      claimKey: null,
      sessionId: "ses_waiting",
      size: "small",
      mode: "exclusive",
      isLong: false,
      boxKey: null,
      title: "live",
      kind: null,
      requestJson: "{}",
      enqueuedAtMs: BASE - 500,
      deadlineMs: BASE + 60_000,
      ownerBroker: "brk_test",
      blockedReason: null,
    })
    db.insertWait({
      id: "wait_dead",
      claimKey: null,
      sessionId: "ses_gone",
      size: "small",
      mode: "exclusive",
      isLong: false,
      boxKey: null,
      title: "dead",
      kind: null,
      requestJson: "{}",
      enqueuedAtMs: oldGrantAt,
      deadlineMs: oldGrantAt + 1_000,
      ownerBroker: "brk_test",
      blockedReason: null,
    })

    // Total expired: 6 raw (3 + 2 + 1 orphan), 2 tasks, 2 queue waits = 10 rows.
    // Batch 1 (budget 3): consumes b1's 3 expired samples; b2/orphan remain.
    expect(db.pruneTelemetryBatch(BASE, 3)).toEqual({
      rawDeleted: 3,
      rollupDeleted: 0,
      tasksDeleted: 0,
      queueWaitsDeleted: 0,
      hasMore: true,
    })
    // Batch 2 (budget 3): consumes b2's 2 + orphan's 1 (exact raw boundary); tasks still remain!
    expect(db.pruneTelemetryBatch(BASE, 3)).toEqual({
      rawDeleted: 3,
      rollupDeleted: 0,
      tasksDeleted: 0,
      queueWaitsDeleted: 0,
      hasMore: true,
    })
    // Batch 3 (budget 2): consumes both tasks (exact task boundary); queue waits still remain!
    expect(db.pruneTelemetryBatch(BASE, 2)).toEqual({
      rawDeleted: 0,
      rollupDeleted: 0,
      tasksDeleted: 2,
      queueWaitsDeleted: 0,
      hasMore: true,
    })
    // Waits/grants stay until the final batch finishes.
    expect(db.getWait("wait_dead")).not.toBeNull()

    // Batch 4 (budget 2): consumes both queue waits (exact overall boundary) -> hasMore: false!
    expect(db.pruneTelemetryBatch(BASE, 2)).toEqual({
      rawDeleted: 0,
      rollupDeleted: 0,
      tasksDeleted: 0,
      queueWaitsDeleted: 2,
      hasMore: false,
    })

    // Retained data is untouched; expired waits/grants are cleaned.
    expect(countRows(dbPath, "_fleet_load_15s")).toBe(2)
    expect(db.getHistory(b1.id, 10).map((s) => s.at_ms)).toEqual([rawCutoff])
    expect(db.getHistory(b2.id, 10).map((s) => s.at_ms)).toEqual([BASE - 1_000])
    expect(db.getTask(t1.task.id)).toBeNull()
    expect(db.getTask(t2.task.id)).toBeNull()
    expect(db.getTask(tRecent.task.id)).not.toBeNull()
    expect(db.getTask(tLive.task.id)?.status).toBe("claimed")
    expect(countRows(dbPath, "_fleet_queue_wait")).toBe(1)
    expect(db.getWait("wait_dead")).toBeNull()
    expect(db.getWait("wait_live")).not.toBeNull()
    expect([...db.getWaitGrantMap().keys()]).toEqual(["small\0ses_waiting"])

    // pruneTelemetry retains its exact return shape.
    expect(db.pruneTelemetry(BASE)).toEqual({ rawDeleted: 0, rollupDeleted: 0, tasksDeleted: 0 })
  })

  test("uses the (box_id, at_ms) primary key for skip-scan and bounded deletes without scanning _fleet_load_15s", () => {
    const dbPath = makeTempDbPath()
    openDb(dbPath)
    const ro = new Database(dbPath, { readonly: true })
    try {
      const plans = [
        ro.query("EXPLAIN QUERY PLAN SELECT box_id, at_ms FROM _fleet_load_15s WHERE box_id > ? ORDER BY box_id ASC, at_ms ASC LIMIT 1").all(0),
        ro.query("EXPLAIN QUERY PLAN SELECT at_ms FROM _fleet_load_15s WHERE box_id = ? AND at_ms < ? ORDER BY at_ms ASC LIMIT 2 OFFSET ?").all(1, BASE, 100),
        ro.query("EXPLAIN QUERY PLAN DELETE FROM _fleet_load_15s WHERE box_id = ? AND at_ms <= ?").all(1, BASE),
      ] as Array<Array<{ detail: string }>>
      for (const plan of plans) {
        const text = plan.map((row) => row.detail).join("; ")
        expect(text).toContain("USING PRIMARY KEY")
        expect(text).not.toContain("SCAN _fleet_load_15s")
      }
    } finally {
      ro.close()
    }
  })
})

describe("durable telemetry prune scheduling", () => {
  test("poll: false never schedules startup prune or automatic GC", async () => {
    const db = openDb()
    const box = db.registerBox({ key: "w1", name: "w1", transport: "ssh", os: "Linux" }, BASE)
    db.insertLoadSample(sample(box.id, BASE - RAW_RETENTION_MS - 60_000))
    const fake = makeFakeTransport()
    const broker = trackBroker(
      createBroker({
        db,
        transport: fake.transport,
        poll: false,
        now: () => BASE,
        boxesFile: MISSING_BOXES_FILE,
        maintenance: { pruneStartupDelayMs: 0, gcStartupDelayMs: 0 },
      }),
    )
    broker.start()
    await Bun.sleep(40)
    expect(db.getMeta("last_prune_at_ms")).toBeNull()
    expect(db.getMeta("last_gc_at_ms")).toBeNull()
    expect(db.getHistory(box.id, 10)).toHaveLength(1)
    expect(fake.calls).toHaveLength(0)
  })

  test("survives sub-hour plugin churn, skips when fresh, and handles corrupt/skewed timestamps", async () => {
    const dbPath = makeTempDbPath()
    let clock = BASE
    const seed = openDb(dbPath)
    const box = seed.registerBox({ key: "w1", name: "w1", transport: "ssh", os: "Darwin" }, clock)
    seed.insertLoadSample(sample(box.id, clock - RAW_RETENTION_MS - 60_000))
    seed.setMeta("last_prune_at_ms", "not-a-number", clock)

    const runShortLivedBroker = async (opts?: { waitForPrune?: boolean }) => {
      const db = openDb(dbPath)
      let batchCalls = 0
      const orig = db.pruneTelemetryBatch.bind(db)
      db.pruneTelemetryBatch = (...args) => {
        batchCalls += 1
        return orig(...args)
      }
      const fake = makeFakeTransport({ osByKey: { w1: "Darwin" } })
      const broker = trackBroker(
        createBroker({
          db,
          transport: fake.transport,
          poll: true,
          now: () => clock,
          boxesFile: MISSING_BOXES_FILE,
          maintenance: { pruneStartupDelayMs: 5, gcStartupDelayMs: 60_000 },
        }),
      )
      broker.start()
      // Never synchronous inside start().
      expect(batchCalls).toBe(0)
      if (opts?.waitForPrune) {
        await waitUntil(() => db.getMeta("last_prune_at_ms") === String(clock))
      } else {
        await Bun.sleep(35)
      }
      broker.stop()
      return { batchCalls, lastPrune: db.getMeta("last_prune_at_ms") }
    }

    // Corrupt timestamp is treated as due -> catches up and records clock.
    const first = await runShortLivedBroker({ waitForPrune: true })
    expect(first.batchCalls).toBe(1)
    expect(first.lastPrune).toBe(String(BASE))
    expect(seed.getHistory(box.id, 10).every((s) => s.at_ms >= BASE - RAW_RETENTION_MS)).toBe(true)

    // Minor forward skew (clock 500ms behind last success) does not re-run.
    clock = BASE - 500
    expect((await runShortLivedBroker()).batchCalls).toBe(0)

    // Reload every 20 minutes: skipped at +20m and +40m, runs at +60m!
    clock = BASE + 20 * 60_000
    seed.insertLoadSample(sample(box.id, clock - RAW_RETENTION_MS - 1_000))
    expect((await runShortLivedBroker()).batchCalls).toBe(0)

    clock = BASE + 40 * 60_000
    expect((await runShortLivedBroker()).batchCalls).toBe(0)

    clock = BASE + PRUNE_INTERVAL_MS
    const due = await runShortLivedBroker({ waitForPrune: true })
    expect(due.batchCalls).toBe(1)
    expect(due.lastPrune).toBe(String(BASE + PRUNE_INTERVAL_MS))
    expect(seed.getHistory(box.id, 20).every((s) => s.at_ms >= clock - RAW_RETENTION_MS)).toBe(true)

    // Large backward clock jump (> interval) does not starve pruning.
    clock = BASE - 2 * PRUNE_INTERVAL_MS
    const rolledBack = await runShortLivedBroker({ waitForPrune: true })
    expect(rolledBack.batchCalls).toBe(1)
    expect(rolledBack.lastPrune).toBe(String(clock))
  })

  test("drains 230k samples on startup in bounded batches without blocking the main thread", async () => {
    const dbPath = makeTempDbPath()
    const db = openDb(dbPath)
    const boxIds: number[] = []
    for (let i = 1; i <= 7; i++) {
      // Paired (not listed online) so startup refresh doesn't add noise to these 7 boxes.
      const b = db.registerBox({ key: `w${i}`, name: `w${i}`, transport: "paired", os: "Darwin" }, BASE)
      boxIds.push(b.id)
    }
    const seeded = seedLoadSamples(dbPath, boxIds, 230_000, BASE)
    expect(seeded.total).toBe(230_000)
    expect(seeded.expectedExpired).toBeGreaterThan(215_000)

    let batchCount = 0
    let maxRowsPerBatch = 0
    let maxBatchMs = 0
    let sawPartialWithoutLastPrune = false
    const orig = db.pruneTelemetryBatch.bind(db)
    db.pruneTelemetryBatch = (nowMs, maxRows) => {
      const t0 = performance.now()
      const res = orig(nowMs, maxRows)
      const dt = performance.now() - t0
      batchCount += 1
      const deleted = res.rawDeleted + res.tasksDeleted + res.queueWaitsDeleted
      if (deleted > maxRowsPerBatch) maxRowsPerBatch = deleted
      if (dt > maxBatchMs) maxBatchMs = dt
      if (res.hasMore && db.getMeta("last_prune_at_ms") === null) {
        sawPartialWithoutLastPrune = true
      }
      return res
    }

    // Count event-loop timer ticks firing between the first and last prune batch.
    let ticksDuringPrune = 0
    const heartbeat = setInterval(() => {
      if (batchCount > 0 && db.getMeta("last_prune_at_ms") === null) {
        ticksDuringPrune += 1
      }
    }, 2)

    try {
      const fake = makeFakeTransport()
      const broker = trackBroker(
        createBroker({
          db,
          transport: fake.transport,
          poll: true,
          now: () => BASE,
          boxesFile: MISSING_BOXES_FILE,
          maintenance: {
            pruneStartupDelayMs: 5,
            pruneBatchSize: DEFAULT_PRUNE_BATCH_SIZE,
            pruneBatchYieldMs: 1,
            pruneMaxBatchesPerPass: 25,
            pruneContinueDelayMs: 5,
            gcStartupDelayMs: 60_000,
          },
        }),
      )

      const startT0 = performance.now()
      broker.start()
      const startMs = performance.now() - startT0
      expect(batchCount).toBe(0)
      expect(startMs).toBeLessThan(200)

      await waitUntil(() => db.getMeta("last_prune_at_ms") === String(BASE), 10_000, 5)
      broker.stop()
    } finally {
      clearInterval(heartbeat)
    }

    expect(maxRowsPerBatch).toBeLessThanOrEqual(DEFAULT_PRUNE_BATCH_SIZE)
    expect(batchCount).toBe(Math.ceil(seeded.expectedExpired / DEFAULT_PRUNE_BATCH_SIZE))
    expect(sawPartialWithoutLastPrune).toBe(true)
    expect(ticksDuringPrune).toBeGreaterThan(5)
    // Generous ceiling so loaded hosts don't flake; each 2k-row batch is typically <10ms.
    expect(maxBatchMs).toBeLessThan(500)
    expect(db.getMeta("prune_lease")).toBeNull()

    // Every expired sample is gone; all retained samples on w1..w7 remain intact.
    const ro = new Database(dbPath, { readonly: true })
    try {
      const expiredLeft = (
        ro.query("SELECT COUNT(*) AS c FROM _fleet_load_15s WHERE at_ms < ?").get(BASE - RAW_RETENTION_MS) as { c: number }
      ).c
      const workerLeft = (
        ro
          .query(`SELECT COUNT(*) AS c FROM _fleet_load_15s WHERE box_id IN (${boxIds.join(",")})`)
          .get() as { c: number }
      ).c
      expect(expiredLeft).toBe(0)
      expect(workerLeft).toBe(seeded.expectedRetained)
    } finally {
      ro.close()
    }
  })

  test("stop() mid-backlog keeps progress, leaves last_prune_at_ms unset, releases lease immediately, and next broker resumes", async () => {
    const dbPath = makeTempDbPath()
    const db1 = openDb(dbPath)
    const box = db1.registerBox({ key: "w1", name: "w1", transport: "paired", os: "Darwin" }, BASE)
    const cutoff = BASE - RAW_RETENTION_MS
    for (let i = 1; i <= 10; i++) db1.insertLoadSample(sample(box.id, cutoff - i * 1_000))

    const firstBatchDone = deferred<void>()
    const orig1 = db1.pruneTelemetryBatch.bind(db1)
    db1.pruneTelemetryBatch = (nowMs, maxRows) => {
      const res = orig1(nowMs, maxRows)
      firstBatchDone.resolve()
      return res
    }

    const b1 = trackBroker(
      createBroker({
        db: db1,
        transport: makeFakeTransport().transport,
        poll: true,
        now: () => BASE,
        boxesFile: MISSING_BOXES_FILE,
        maintenance: {
          pruneStartupDelayMs: 2,
          pruneBatchSize: 3,
          pruneBatchYieldMs: 500,
          pruneMaxBatchesPerPass: 10,
          gcStartupDelayMs: 60_000,
        },
      }),
    )
    b1.start()
    await firstBatchDone.promise
    // Stop while paused in the 500ms yield between batch 1 and batch 2, then close db1 right away.
    b1.stop()
    expect(db1.getMeta("last_prune_at_ms")).toBeNull()
    expect(db1.getMeta("prune_lease")).toBeNull()
    expect(db1.getHistory(box.id, 20)).toHaveLength(7)
    db1.close()

    // Replacement broker finishes the remaining 7 rows without waiting for the 60s lease TTL.
    const db2 = openDb(dbPath)
    const b2 = trackBroker(
      createBroker({
        db: db2,
        transport: makeFakeTransport().transport,
        poll: true,
        now: () => BASE + 100,
        boxesFile: MISSING_BOXES_FILE,
        maintenance: {
          pruneStartupDelayMs: 2,
          pruneBatchSize: 3,
          pruneBatchYieldMs: 1,
          pruneMaxBatchesPerPass: 2,
          pruneContinueDelayMs: 5,
          gcStartupDelayMs: 60_000,
        },
      }),
    )
    b2.start()
    await waitUntil(() => db2.getMeta("last_prune_at_ms") === String(BASE + 100))
    b2.stop()
    expect(db2.getHistory(box.id, 20)).toHaveLength(0)
    expect(db2.getMeta("prune_lease")).toBeNull()
  })

  test("prune error leaves last_prune_at_ms unchanged, releases lease, and retries", async () => {
    const db = openDb()
    const box = db.registerBox({ key: "w1", name: "w1", transport: "paired", os: "Darwin" }, BASE)
    db.insertLoadSample(sample(box.id, BASE - RAW_RETENTION_MS - 5_000))
    const oldSuccess = BASE - 2 * PRUNE_INTERVAL_MS
    db.setMeta("last_prune_at_ms", String(oldSuccess), oldSuccess)

    let shouldFail = true
    let attempts = 0
    const orig = db.pruneTelemetryBatch.bind(db)
    db.pruneTelemetryBatch = (nowMs, maxRows) => {
      attempts += 1
      if (shouldFail) throw new Error("simulated sqlite busy")
      return orig(nowMs, maxRows)
    }

    const broker = trackBroker(
      createBroker({
        db,
        transport: makeFakeTransport().transport,
        poll: true,
        now: () => BASE,
        boxesFile: MISSING_BOXES_FILE,
        maintenance: {
          pruneStartupDelayMs: 2,
          retryDelayMs: 25,
          gcStartupDelayMs: 60_000,
        },
      }),
    )
    broker.start()
    await waitUntil(() => attempts >= 1)
    expect(db.getMeta("last_prune_at_ms")).toBe(String(oldSuccess))
    expect(db.getMeta("prune_lease")).toBeNull()

    shouldFail = false
    await waitUntil(() => db.getMeta("last_prune_at_ms") === String(BASE))
    expect(db.getHistory(box.id, 10)).toHaveLength(0)
  })

  test("prevents concurrent prune across two brokers sharing one DB file", async () => {
    const dbPath = makeTempDbPath()
    const db1 = openDb(dbPath)
    const db2 = openDb(dbPath)
    const box = db1.registerBox({ key: "w1", name: "w1", transport: "paired", os: "Darwin" }, BASE)
    for (let i = 1; i <= 6; i++) db1.insertLoadSample(sample(box.id, BASE - RAW_RETENTION_MS - i * 1_000))

    let b1Batches = 0
    let b2Batches = 0
    const orig1 = db1.pruneTelemetryBatch.bind(db1)
    db1.pruneTelemetryBatch = (n, m) => {
      b1Batches += 1
      return orig1(n, m)
    }
    const orig2 = db2.pruneTelemetryBatch.bind(db2)
    db2.pruneTelemetryBatch = (n, m) => {
      b2Batches += 1
      return orig2(n, m)
    }

    const b1 = trackBroker(
      createBroker({
        db: db1,
        transport: makeFakeTransport().transport,
        poll: true,
        now: () => BASE,
        boxesFile: MISSING_BOXES_FILE,
        maintenance: {
          pruneStartupDelayMs: 2,
          pruneBatchSize: 2,
          pruneBatchYieldMs: 40,
          pruneMaxBatchesPerPass: 10,
          gcStartupDelayMs: 60_000,
        },
      }),
    )
    b1.start()
    await waitUntil(() => b1Batches === 1)
    expect(db2.getMeta("prune_lease")).not.toBeNull()

    const b2 = trackBroker(
      createBroker({
        db: db2,
        transport: makeFakeTransport().transport,
        poll: true,
        now: () => BASE,
        boxesFile: MISSING_BOXES_FILE,
        maintenance: {
          pruneStartupDelayMs: 2,
          pruneBatchSize: 2,
          pruneBatchYieldMs: 5,
          retryDelayMs: 20,
          gcStartupDelayMs: 60_000,
        },
      }),
    )
    b2.start()

    await waitUntil(() => db1.getMeta("last_prune_at_ms") === String(BASE))
    await Bun.sleep(40)
    expect(b1Batches).toBe(3)
    expect(b2Batches).toBe(0)
  })
})

describe("durable automatic GC scheduling, safety, and concurrency", () => {
  test("survives sub-hour plugin churn, respects all opt-outs and worktree safety gates", async () => {
    const dbPath = makeTempDbPath()
    let clock = BASE
    const seed = openDb(dbPath)

    // Eligible online Linux worker (plus one with an active task for safety-gate verification).
    const w1 = seed.registerBox({ key: "w1", name: "w1", transport: "paired", os: "Linux" }, clock)
    seed.registerBox({ key: "w-optout", name: "w-optout", transport: "paired", os: "Linux", gc_enabled: false }, clock)
    seed.registerBox({ key: "w-monitor", name: "w-monitor", transport: "paired", os: "Linux", role: "monitor" }, clock)
    seed.registerBox({ key: "w-disabled", name: "w-disabled", transport: "paired", os: "Linux", state: "disabled" }, clock)
    seed.registerBox({ key: "w-retired", name: "w-retired", transport: "paired", os: "Linux", state: "retired" }, clock)
    seed.registerBox({ key: "w-mac", name: "w-mac", transport: "paired", os: "Darwin" }, clock)
    seed.registerBox({ key: "w-offline", name: "w-offline", transport: "paired", os: "Linux" }, clock)

    const wtRoot = "/home/me/projects/zz_worktrees"
    const lockedPath = `${wtRoot}/acme__app--tsk_11111111`
    const activeTaskPath = `${wtRoot}/acme__app--tsk_22222222`
    const inUsePath = `${wtRoot}/acme__app--tsk_33333333`
    const dirtyPath = `${wtRoot}/acme__app--tsk_44444444`
    const freshPath = `${wtRoot}/acme__app--tsk_55555555`
    const stalePath = `${wtRoot}/acme__app--tsk_66666666`

    // Active task owning lockedPath and id tsk_22222222.
    seed.claimTask({
      id: "tsk_22222222",
      boxId: w1.id,
      title: "active",
      nowMs: clock,
      repos: [
        {
          repoSlug: "acme/app",
          checkoutPath: lockedPath,
          targetCommit: null,
          targetBranch: null,
          mode: "exclusive",
        },
      ],
    })

    const oldSec = Math.floor((clock - GC_TTL_MS - 3_600_000) / 1000)
    const freshSec = Math.floor((clock - 60_000) / 1000)
    // Disk below GC_WARM_KEEP_DISK_BYTES (22 GiB) so stalePath is eligible, above GC_LOW_DISK_BYTES (10 GiB).
    const diskBytes = 15 * 1024 * 1024 * 1024
    const wtLine = (p: string, mtime: number, dirty = 0, inUse = 0) =>
      ["WT", p, String(mtime), "1", "/home/me/projects/app/.git", "deadbeef", String(dirty), String(inUse), "1"].join("\t")
    const w1Scan = [
      `DISK\t${diskBytes}`,
      `WT_ROOT\t${wtRoot}`,
      wtLine(lockedPath, oldSec),
      wtLine(activeTaskPath, oldSec),
      wtLine(inUsePath, oldSec, 0, 1),
      wtLine(dirtyPath, oldSec, 1, 0),
      wtLine(freshPath, freshSec),
      wtLine(stalePath, oldSec),
    ].join("\n")

    const paired: PairedMachineInfo[] = [
      { id: "w1", status: { type: "online", os: "Linux", arch: "x64", version: "1.0" } },
      { id: "w-optout", status: { type: "online", os: "Linux", arch: "x64", version: "1.0" } },
      { id: "w-monitor", status: { type: "online", os: "Linux", arch: "x64", version: "1.0" } },
      { id: "w-disabled", status: { type: "online", os: "Linux", arch: "x64", version: "1.0" } },
      { id: "w-retired", status: { type: "online", os: "Linux", arch: "x64", version: "1.0" } },
      { id: "w-mac", status: { type: "online", os: "Darwin", arch: "arm64", version: "1.0" } },
      { id: "w-offline", status: { type: "offline", os: "Linux", arch: "x64", version: "1.0" } },
    ]

    const boot = async (expectGc: boolean) => {
      const db = openDb(dbPath)
      const fake = makeFakeTransport({
        paired,
        osByKey: { "w-mac": "Darwin" },
        onRun: (box, kind) => {
          if (box.key === "w1" && kind === "gcList") return w1Scan
          if (box.key === "w1" && kind === "gcRemove") {
            return `DISK_BEFORE\t${diskBytes}\nREMOVED\t${stalePath}\nDISK_AFTER\t${diskBytes + 1024}\n`
          }
          return undefined
        },
      })
      const broker = trackBroker(
        createBroker({
          db,
          transport: fake.transport,
          poll: true,
          now: () => clock,
          boxesFile: MISSING_BOXES_FILE,
          maintenance: { pruneStartupDelayMs: 60_000, gcStartupDelayMs: 5 },
        }),
      )
      broker.start()
      if (expectGc) {
        await waitUntil(() => db.getMeta("last_gc_at_ms") === String(clock))
      } else {
        await Bun.sleep(40)
      }
      broker.stop()
      return fake.calls
    }

    const firstCalls = await boot(true)
    const gcCalls = firstCalls.filter((c) => c.kind === "gcList" || c.kind === "gcRemove" || c.kind === "idleSweep")
    // Only w1 was touched — never master, opt-out, monitor, disabled, retired, mac, or offline.
    expect([...new Set(gcCalls.map((c) => c.boxKey))]).toEqual(["w1"])
    // w1 has an active task so idleSweep must NOT run on it.
    expect(gcCalls.some((c) => c.kind === "idleSweep")).toBe(false)
    const removeCalls = gcCalls.filter((c) => c.kind === "gcRemove")
    expect(removeCalls).toHaveLength(1)
    expect(removeCalls[0].script).toContain(stalePath)
    for (const protectedPath of [lockedPath, activeTaskPath, inUsePath, dirtyPath, freshPath]) {
      expect(removeCalls[0].script).not.toContain(protectedPath)
    }
    expect(seed.getMeta("gc_lease")).toBeNull()

    // Reload at +20m and +40m: skipped because last_gc_at_ms is fresh.
    clock = BASE + 20 * 60_000
    expect((await boot(false)).some((c) => c.kind === "gcList")).toBe(false)
    clock = BASE + 40 * 60_000
    expect((await boot(false)).some((c) => c.kind === "gcList")).toBe(false)

    // Reload at +60m: runs again!
    clock = BASE + GC_INTERVAL_MS
    expect((await boot(true)).some((c) => c.boxKey === "w1" && c.kind === "gcList")).toBe(true)
  })

  test("fleet-wide clean() skips idle sweep on gc_enabled=false and monitor Linux boxes; explicit box clean still sweeps", async () => {
    const db = openDb()
    db.registerBox({ key: "w-on", name: "w-on", transport: "ssh", os: "Linux" }, BASE)
    db.registerBox({ key: "w-off", name: "w-off", transport: "ssh", os: "Linux", gc_enabled: false }, BASE)
    db.registerBox({ key: "w-mon", name: "w-mon", transport: "ssh", os: "Linux", role: "monitor" }, BASE)

    const fake = makeFakeTransport()
    const broker = trackBroker(
      createBroker({ db, transport: fake.transport, poll: false, now: () => BASE, boxesFile: MISSING_BOXES_FILE }),
    )
    await broker.clean({ dry_run: false })
    const swept = fake.calls.filter((c) => c.kind === "idleSweep").map((c) => c.boxKey)
    expect(swept).toEqual(["w-on"])

    fake.calls.length = 0
    await broker.clean({ box: "w-off", dry_run: false })
    expect(fake.calls.filter((c) => c.kind === "idleSweep").map((c) => c.boxKey)).toEqual(["w-off"])
  })

  test("does not update last_gc_at_ms on box error, all-offline fleet, or unprobed empty DB; retries after failure", async () => {
    // 1. Online box error -> no timestamp update, retries and succeeds.
    const db = openDb()
    const paired: PairedMachineInfo[] = [
      { id: "w1", status: { type: "online", os: "Linux", arch: "x64", version: "1.0" } },
    ]
    let failGc = true
    let gcAttempts = 0
    const fake = makeFakeTransport({
      paired,
      onRun: (box, kind) => {
        if (box.key === "w1" && kind === "gcList") {
          gcAttempts += 1
          if (failGc) throw new Error("ssh timeout")
        }
        return undefined
      },
    })
    const broker = trackBroker(
      createBroker({
        db,
        transport: fake.transport,
        poll: true,
        now: () => BASE,
        boxesFile: MISSING_BOXES_FILE,
        maintenance: { pruneStartupDelayMs: 60_000, gcStartupDelayMs: 5, retryDelayMs: 25 },
      }),
    )
    broker.start()
    await waitUntil(() => gcAttempts >= 1)
    await waitUntil(() => db.getMeta("gc_lease") === null)
    expect(db.getMeta("last_gc_at_ms")).toBeNull()

    failGc = false
    await waitUntil(() => db.getMeta("last_gc_at_ms") === String(BASE))
    broker.stop()

    // 2. All eligible boxes offline -> no gcList, no last_gc_at_ms.
    const dbOff = openDb()
    dbOff.registerBox({ key: "w-down", name: "w-down", transport: "paired", os: "Linux" }, BASE)
    const fakeOff = makeFakeTransport({
      paired: [{ id: "w-down", status: { type: "offline", os: "Linux", arch: "x64", version: "1.0" } }],
    })
    const bOff = trackBroker(
      createBroker({
        db: dbOff,
        transport: fakeOff.transport,
        poll: true,
        now: () => BASE,
        boxesFile: MISSING_BOXES_FILE,
        maintenance: { pruneStartupDelayMs: 60_000, gcStartupDelayMs: 5, retryDelayMs: 60_000 },
      }),
    )
    bOff.start()
    await Bun.sleep(40)
    expect(fakeOff.calls.some((c) => c.kind === "gcList" || c.kind === "idleSweep")).toBe(false)
    expect(dbOff.getMeta("last_gc_at_ms")).toBeNull()
    bOff.stop()

    // 3. Parked initial discovery on empty DB -> does not stamp last_gc_at_ms.
    const dbEmpty = openDb()
    const gate = deferred<PairedMachineInfo[]>()
    const fakeEmpty = makeFakeTransport({ onListPaired: () => gate.promise })
    const bEmpty = trackBroker(
      createBroker({
        db: dbEmpty,
        transport: fakeEmpty.transport,
        poll: true,
        now: () => BASE,
        boxesFile: MISSING_BOXES_FILE,
        maintenance: {
          pruneStartupDelayMs: 60_000,
          gcStartupDelayMs: 2,
          gcStartupRefreshWaitMs: 10,
          retryDelayMs: 60_000,
        },
      }),
    )
    bEmpty.start()
    await Bun.sleep(40)
    expect(dbEmpty.getMeta("last_gc_at_ms")).toBeNull()
    bEmpty.stop()
    gate.resolve([])

    // 4. Mac-only fleet after refresh completes -> stamps last_gc_at_ms with zero GC RPCs.
    const dbMac = openDb()
    const fakeMac = makeFakeTransport({
      paired: [{ id: "m1", status: { type: "online", os: "Darwin", arch: "arm64", version: "1.0" } }],
      osByKey: { m1: "Darwin" },
    })
    const bMac = trackBroker(
      createBroker({
        db: dbMac,
        transport: fakeMac.transport,
        poll: true,
        now: () => BASE,
        boxesFile: MISSING_BOXES_FILE,
        maintenance: { pruneStartupDelayMs: 60_000, gcStartupDelayMs: 5 },
      }),
    )
    bMac.start()
    await waitUntil(() => dbMac.getMeta("last_gc_at_ms") === String(BASE))
    expect(fakeMac.calls.some((c) => c.kind === "gcList" || c.kind === "idleSweep")).toBe(false)
    bMac.stop()
  })

  test("prevents concurrent auto GC across a reload while a remote scan is in flight and aborts stopped broker cleanly", async () => {
    const dbPath = makeTempDbPath()
    const db1 = openDb(dbPath)
    const db2 = openDb(dbPath)
    const paired: PairedMachineInfo[] = [
      { id: "w1", status: { type: "online", os: "Linux", arch: "x64", version: "1.0" } },
      { id: "w2", status: { type: "online", os: "Linux", arch: "x64", version: "1.0" } },
    ]
    const wtRoot = "/home/me/projects/zz_worktrees"
    const oldSec = Math.floor((BASE - GC_TTL_MS - 3_600_000) / 1000)
    const staleScan = [
      `DISK\t${15 * 1024 * 1024 * 1024}`,
      `WT_ROOT\t${wtRoot}`,
      `WT\t${wtRoot}/acme__app--tsk_aaaa1111\t${oldSec}\t1\t/home/me/projects/app/.git\tdeadbeef\t0\t0\t1`,
    ].join("\n")

    const b1ScanStarted = deferred<void>()
    const b1ScanRelease = deferred<string>()
    const fake1 = makeFakeTransport({
      paired,
      onRun: async (box, kind) => {
        if (box.key === "w1" && kind === "gcList") {
          b1ScanStarted.resolve()
          return b1ScanRelease.promise
        }
        return undefined
      },
    })
    const fake2 = makeFakeTransport({ paired })

    const b1 = trackBroker(
      createBroker({
        db: db1,
        transport: fake1.transport,
        poll: true,
        now: () => BASE,
        boxesFile: MISSING_BOXES_FILE,
        maintenance: { pruneStartupDelayMs: 60_000, gcStartupDelayMs: 2 },
      }),
    )
    b1.start()
    await b1ScanStarted.promise
    expect(db2.getMeta("gc_lease")).not.toBeNull()

    // Simulate reload: stop b1 while its w1 gcList is still in flight, start b2.
    b1.stop()
    // b1 MUST keep gc_lease until the in-flight remote call settles.
    expect(db2.getMeta("gc_lease")).not.toBeNull()

    const b2 = trackBroker(
      createBroker({
        db: db2,
        transport: fake2.transport,
        poll: true,
        now: () => BASE + 1_000,
        boxesFile: MISSING_BOXES_FILE,
        maintenance: { pruneStartupDelayMs: 60_000, gcStartupDelayMs: 2, retryDelayMs: 15 },
      }),
    )
    b2.start()
    await Bun.sleep(40)
    expect(fake2.calls.some((c) => c.kind === "gcList")).toBe(false)

    // Let b1's in-flight scan finish: b1 must NOT delete, sweep, scan w2, or stamp last_gc_at_ms.
    b1ScanRelease.resolve(staleScan)
    await waitUntil(() => db2.getMeta("last_gc_at_ms") === String(BASE + 1_000))

    expect(fake1.calls.some((c) => c.kind === "gcRemove" || c.kind === "idleSweep")).toBe(false)
    expect(fake1.calls.some((c) => c.boxKey === "w2" && c.kind === "gcList")).toBe(false)
    expect(fake2.calls.filter((c) => c.kind === "gcList").map((c) => c.boxKey)).toEqual(["w1", "w2"])
    expect(db2.getMeta("gc_lease")).toBeNull()
  })

  test("same-broker stop/start during in-flight auto GC does not overlap and reschedules after completion", async () => {
    const db = openDb()
    const paired: PairedMachineInfo[] = [
      { id: "w1", status: { type: "online", os: "Linux", arch: "x64", version: "1.0" } },
    ]
    let active = 0
    let maxActive = 0
    let scans = 0
    const firstStarted = deferred<void>()
    const firstRelease = deferred<void>()
    const fake = makeFakeTransport({
      paired,
      onRun: async (box, kind) => {
        if (box.key === "w1" && kind === "gcList") {
          scans += 1
          active += 1
          if (active > maxActive) maxActive = active
          try {
            if (scans === 1) {
              firstStarted.resolve()
              await firstRelease.promise
            }
          } finally {
            active -= 1
          }
        }
        return undefined
      },
    })

    let clock = BASE
    const broker = trackBroker(
      createBroker({
        db,
        transport: fake.transport,
        poll: true,
        now: () => clock,
        boxesFile: MISSING_BOXES_FILE,
        maintenance: { pruneStartupDelayMs: 60_000, gcStartupDelayMs: 2 },
      }),
    )
    broker.start()
    await firstStarted.promise

    broker.stop()
    clock = BASE + 500
    broker.start()
    await Bun.sleep(25)
    expect(scans).toBe(1)

    firstRelease.resolve()
    await waitUntil(() => db.getMeta("last_gc_at_ms") === String(BASE + 500))
    expect(maxActive).toBe(1)
    expect(scans).toBe(2)
  })

  test("serializes manual non-dry clean and automatic GC on the same box", async () => {
    const db = openDb()
    const paired: PairedMachineInfo[] = [
      { id: "w1", status: { type: "online", os: "Linux", arch: "x64", version: "1.0" } },
    ]
    let active = 0
    let maxActive = 0
    let scans = 0
    const firstStarted = deferred<void>()
    const firstRelease = deferred<void>()
    const fake = makeFakeTransport({
      paired,
      onRun: async (box, kind) => {
        if (box.key === "w1" && kind === "gcList") {
          scans += 1
          active += 1
          if (active > maxActive) maxActive = active
          try {
            if (scans === 1) {
              firstStarted.resolve()
              await firstRelease.promise
            }
          } finally {
            active -= 1
          }
        }
        return undefined
      },
    })

    const broker = trackBroker(
      createBroker({
        db,
        transport: fake.transport,
        poll: true,
        now: () => BASE,
        boxesFile: MISSING_BOXES_FILE,
        maintenance: { pruneStartupDelayMs: 60_000, gcStartupDelayMs: 15 },
      }),
    )
    await broker.refresh({ repos: false })
    const manual = broker.clean({ box: "w1", dry_run: false })
    await firstStarted.promise

    broker.start()
    await Bun.sleep(40)
    // Auto GC must wait behind the in-flight manual clean on w1.
    expect(scans).toBe(1)

    firstRelease.resolve()
    await manual
    await waitUntil(() => db.getMeta("last_gc_at_ms") === String(BASE))
    expect(maxActive).toBe(1)
    expect(scans).toBe(2)
  })
})