import { afterEach, describe, expect, test } from "bun:test"
import { Database } from "bun:sqlite"
import { mkdtempSync, rmSync, statSync } from "node:fs"
import { tmpdir } from "node:os"
import path from "node:path"
import { FleetDb } from "./db.ts"
import {
  DEFAULT_GRACE_SEC,
  DEFAULT_STATS_WINDOW_MS,
  RAW_RETENTION_MS,
  STALE_AFTER_MS,
  TASK_RETENTION_MS,
  TIER_A_INTERVAL_MS,
  WAIT_GRANT_RETENTION_MS,
} from "./types.ts"
import type { CheckoutRow, LoadSample } from "./types.ts"

/** Minute-aligned base timestamp so bucket math is obvious in assertions. */
const BASE = 1_699_999_980_000

const openDbs: FleetDb[] = []

function openDb(): FleetDb {
  const db = FleetDb.open(":memory:")
  openDbs.push(db)
  return db
}

afterEach(() => {
  while (openDbs.length > 0) openDbs.pop()?.close()
})

function sample(boxId: number, atMs: number, overrides: Partial<LoadSample> = {}): LoadSample {
  return {
    box_id: boxId,
    at_ms: atMs,
    load1: 1,
    load5: 1,
    load15: 1,
    cpu_pct: 10,
    mem_used: 1_000,
    mem_avail: 8_000,
    mem_total: 16_000,
    pressure: "normal",
    psi_some: 0,
    psi_full: 0,
    disk_free: 1_000_000,
    disk_total: 2_000_000,
    ext_claims: 0,
    ...overrides,
  }
}

function checkout(
  checkoutPath: string,
  repoSlug: string,
  overrides: Partial<Omit<CheckoutRow, "box_id">> = {},
): Omit<CheckoutRow, "box_id"> {
  return {
    path: checkoutPath,
    common_git_dir: null,
    repo_slug: repoSlug,
    remote_url: null,
    branch: "main",
    head_sha: "abc123",
    dirty: 0,
    dirty_count: 0,
    is_worktree: 0,
    owner_session: null,
    checked_at_ms: BASE,
    ...overrides,
  }
}

describe("boxes", () => {
  test("registerBox preserves probe fields, promotes masters, and protects local", () => {
    const db = openDb()

    const first = db.registerBox({ key: "w1", name: "w1", transport: "ssh", machine_uid: "uid-1" }, BASE)
    db.updateBoxDiscovery(
      "w1",
      {
        cores: 16,
        ram_bytes: 64,
        last_seen_ms: BASE + 10,
        connection_type: "ssh",
        connection_path: "w1.example",
      },
      BASE + 10,
    )

    // A re-registration without probe fields must not wipe what discovery learned.
    const again = db.registerBox({ key: "w1", name: "renamed", transport: "ssh" }, BASE + 20)
    expect(again.id).toBe(first.id)
    expect(again.name).toBe("renamed")
    expect(again.cores).toBe(16)
    expect(again.ram_bytes).toBe(64)
    expect(again.connection_path).toBe("w1.example")
    expect(again.machine_uid).toBe("uid-1")
    expect(again.created_at_ms).toBe(BASE)
    expect(again.updated_at_ms).toBe(BASE + 20)
    expect(db.findBoxByMachineUid("uid-1")?.key).toBe("w1")

    // key 'local' / transport 'local' are masters even without is_master.
    const local = db.registerBox({ key: "local", transport: "paired", is_master: false })
    expect(local.is_master).toBe(1)
    expect(local.role).toBe("master")

    expect(db.removeBox("local")).toBe(false)
    expect(db.getBox("local")).not.toBeNull()
    expect(db.removeBox("w1")).toBe(true)
    expect(db.getBox("w1")).toBeNull()
  })

  test("gc_enabled defaults to auto and stores explicit overrides", () => {
    const db = openDb()

    const auto = db.registerBox({ key: "auto", name: "auto", transport: "ssh", os: "linux" }, BASE)
    expect(auto.gc_enabled).toBeNull()

    expect(db.registerBox({ key: "on", name: "on", transport: "ssh", gc_enabled: true }, BASE).gc_enabled).toBe(1)
    expect(db.registerBox({ key: "off", name: "off", transport: "ssh", gc_enabled: false }, BASE).gc_enabled).toBe(0)

    // An undefined override keeps what was stored; an explicit null returns to auto.
    expect(db.registerBox({ key: "on", name: "on2", transport: "ssh" }, BASE + 1).gc_enabled).toBe(1)
    expect(db.registerBox({ key: "on", name: "on3", transport: "ssh", gc_enabled: null }, BASE + 2).gc_enabled).toBeNull()
    expect(db.getBox("off")?.gc_enabled).toBe(0)
  })

  test("updateBoxDiscovery stores, keeps and clears home_dir", () => {
    const db = openDb()
    expect(db.registerBox({ key: "w1", name: "w1", transport: "ssh" }, BASE).home_dir).toBeNull()

    db.updateBoxDiscovery("w1", { home_dir: "/home/worker" }, BASE + 1)
    expect(db.getBox("w1")?.home_dir).toBe("/home/worker")

    // A patch that does not mention home_dir keeps what the probe learned.
    db.updateBoxDiscovery("w1", { worker_version: "0.3.0" }, BASE + 2)
    expect(db.getBox("w1")?.home_dir).toBe("/home/worker")
    expect(db.getBox("w1")?.worker_version).toBe("0.3.0")

    // Explicit null forgets it, so ~/ scan roots stay unexpanded.
    db.updateBoxDiscovery("w1", { home_dir: null }, BASE + 3)
    expect(db.getBox("w1")?.home_dir).toBeNull()
  })
})

describe("master exclusion trigger", () => {
  test("refuses tasks on local, is_master = 1 and role = 'master' boxes", () => {
    const db = openDb()

    const local = db.registerBox({ key: "local", transport: "local" })
    expect(local.is_master).toBe(1)
    expect(local.role).toBe("master")
    expect(() => db.claimTask({ boxId: local.id, title: "nope" })).toThrow(
      /master box cannot be assigned tasks/,
    )

    const flagged = db.registerBox({ key: "flagged", name: "flagged", transport: "ssh", is_master: true })
    expect(flagged.is_master).toBe(1)
    expect(() => db.claimTask({ boxId: flagged.id, title: "nope" })).toThrow(
      /master box cannot be assigned tasks/,
    )

    const roleOnly = db.registerBox({ key: "role", name: "role", transport: "ssh", role: "master" })
    expect(roleOnly.is_master).toBe(0)
    expect(() => db.claimTask({ boxId: roleOnly.id, title: "nope" })).toThrow(
      /master box cannot be assigned tasks/,
    )

    expect(db.listTasks()).toHaveLength(0)

    // A normal worker is still claimable.
    const worker = db.registerBox({ key: "worker", name: "worker", transport: "ssh" })
    const claim = db.claimTask({ boxId: worker.id, title: "ok" })
    expect(claim.task.box_key).toBe("worker")

    // Moving an existing task onto a master is rejected by the UPDATE trigger too.
    const raw = (db as unknown as { db: Database }).db
    expect(() =>
      raw.prepare("UPDATE _fleet_task SET box_id = ? WHERE id = ?").run(local.id, claim.task.id),
    ).toThrow(/master box cannot be assigned tasks/)
    expect(db.getTask(claim.task.id)?.box_key).toBe("worker")
  })
})

describe("claims and leases", () => {
  test("claimKey is idempotent and fences increment per box", () => {
    const db = openDb()
    const box = db.registerBox({ key: "w1", name: "w1", transport: "ssh" })

    const first = db.claimTask({ boxId: box.id, title: "scan", claimKey: "k-1", nowMs: BASE })
    expect(first.existing).toBe(false)
    expect(first.task.id.startsWith("tsk_")).toBe(true)
    expect(first.task.fence).toBe(1)
    expect(first.task.grace_sec).toBe(DEFAULT_GRACE_SEC)
    expect(first.task.has_run_shell).toBe(0)
    expect(first.task.last_exit_code).toBeNull()
    expect(first.task.lease_expires_at_ms).toBe(BASE + DEFAULT_GRACE_SEC * 1000)

    const second = db.claimTask({ boxId: box.id, title: "scan again", claimKey: "k-1", nowMs: BASE + 5_000 })
    expect(second.existing).toBe(true)
    expect(second.task.id).toBe(first.task.id)
    expect(second.task.title).toBe("scan")

    // Only one active exclusive task may hold a box at a time.
    db.releaseTask(first.task.id, { status: "done", nowMs: BASE + 6_000 })
    const next = db.claimTask({ boxId: box.id, title: "other", nowMs: BASE + 10_000 })
    expect(next.existing).toBe(false)
    expect(next.task.fence).toBe(2)

    expect(db.listTasks({ boxKey: "w1" })).toHaveLength(2)
    expect(db.getTaskByClaimKey("k-1")?.id).toBe(first.task.id)
  })

  test("a reused claimKey frees itself from a finished claim", () => {
    const db = openDb()
    const box = db.registerBox({ key: "w1", name: "w1", transport: "ssh" })

    const first = db.claimTask({ boxId: box.id, title: "scan", claimKey: "k-1", nowMs: BASE })
    expect(first.existing).toBe(false)
    db.releaseTask(first.task.id, { status: "done", nowMs: BASE + 1_000 })

    const retry = db.claimTask({ boxId: box.id, title: "scan again", claimKey: "k-1", nowMs: BASE + 2_000 })
    expect(retry.existing).toBe(false)
    expect(retry.task.id).not.toBe(first.task.id)
    expect(retry.task.status).toBe("claimed")
    expect(retry.task.claim_key).toBe("k-1")
    // The finished row keeps its terminal status, and the key moved to the new row.
    expect(db.getTask(first.task.id)?.status).toBe("done")
    expect(db.getTask(first.task.id)?.claim_key).toBeNull()
    expect(db.getTaskByClaimKey("k-1")?.id).toBe(retry.task.id)
  })

  test("a reused claimKey on another live box frees the key, not the old claim", () => {
    const db = openDb()
    const w1 = db.registerBox({ key: "w1", name: "w1", transport: "ssh" })
    const w2 = db.registerBox({ key: "w2", name: "w2", transport: "ssh" })

    const first = db.claimTask({ boxId: w1.id, title: "scan", claimKey: "k-1", nowMs: BASE })
    const retry = db.claimTask({ boxId: w2.id, title: "scan", claimKey: "k-1", nowMs: BASE + 1_000 })

    expect(retry.existing).toBe(false)
    expect(retry.task.id).not.toBe(first.task.id)
    expect(retry.task.box_id).toBe(w2.id)
    expect(retry.task.status).toBe("claimed")

    // The first claim is still live on w1; only its claim_key was released.
    const still = db.getTask(first.task.id)
    expect(still?.status).toBe("claimed")
    expect(still?.claim_key).toBeNull()
    expect(db.getTaskByClaimKey("k-1")?.id).toBe(retry.task.id)
  })

  test("releaseTask marks the task done and frees repo locks", () => {
    const db = openDb()
    const box = db.registerBox({ key: "w1", name: "w1", transport: "ssh" })
    const claimed = db.claimTask({
      boxId: box.id,
      title: "multi-repo",
      claimKey: "k-1",
      nowMs: BASE,
      repos: [
        {
          repoSlug: "https://github.com/AnomalyCo/OpenCode.git",
          checkoutPath: "/work/opencode",
          targetCommit: "deadbeef",
          targetBranch: "main",
          mode: "exclusive",
        },
      ],
    })

    expect(claimed.task.repos).toHaveLength(1)
    expect(claimed.task.repos[0]?.repo_slug).toBe("anomalyco/opencode")
    expect(claimed.task.repos[0]?.active_lock).toBe(1)

    const released = db.releaseTask(claimed.task.id, { status: "done", nowMs: BASE + 5_000 })
    expect(released?.status).toBe("done")
    expect(released?.ended_at_ms).toBe(BASE + 5_000)
    expect(released?.repos[0]?.active_lock).toBe(0)
    expect(db.listTasks({ activeOnly: true })).toHaveLength(0)
  })

  test("expireStaleTasks expires overdue leases only", () => {
    const db = openDb()
    const box = db.registerBox({ key: "w1", name: "w1", transport: "ssh" })

    const live = db.claimTask({ boxId: box.id, title: "live", graceSec: 600, nowMs: BASE })
    const doomed = db.claimTask({
      boxId: box.id,
      title: "doomed",
      mode: "readonly",
      graceSec: 1,
      nowMs: BASE,
      repos: [
        {
          repoSlug: "anomalyco/opencode",
          checkoutPath: "/work/opencode",
          targetCommit: null,
          targetBranch: null,
          mode: "exclusive",
        },
      ],
    })

    const expired = db.expireStaleTasks(BASE + 2_000)
    expect(expired.map((task) => task.id)).toEqual([doomed.task.id])
    expect(expired[0]?.status).toBe("expired")
    expect(expired[0]?.ended_at_ms).toBe(BASE + 2_000)
    expect(expired[0]?.repos[0]?.active_lock).toBe(0)

    expect(db.getTask(live.task.id)?.status).toBe("claimed")
    expect(db.listTasks({ activeOnly: true }).map((task) => task.id)).toEqual([live.task.id])
    expect(db.expireStaleTasks(BASE + 2_000)).toHaveLength(0)
  })

  test("bindShell binds a live task and releaseTasksByShell closes by shell", () => {
    const db = openDb()
    const box = db.registerBox({ key: "w1", name: "w1", transport: "ssh" })
    const claimed = db.claimTask({ boxId: box.id, title: "t", ownerSession: "ses_1", nowMs: BASE })

    const bound = db.bindShell(claimed.task.id, "shell_1", BASE + 1_000)
    expect(bound?.id).toBe(claimed.task.id)
    expect(bound?.shell_id).toBe("shell_1")
    expect(bound?.status).toBe("running")
    expect(bound?.has_run_shell).toBe(1)

    const released = db.releaseTasksByShell("shell_1", "cancelled", BASE + 2_000)
    expect(released).toHaveLength(1)
    expect(released[0]?.status).toBe("cancelled")
    expect(released[0]?.ended_at_ms).toBe(BASE + 2_000)
    expect(db.listTasks({ activeOnly: true })).toHaveLength(0)
  })

  test("claimTask nests inside an outer immediate transaction", () => {
    const db = openDb()
    const box = db.registerBox({ key: "w1", name: "w1", transport: "ssh" })

    const result = db.withImmediateTransaction(() =>
      db.claimTask({ boxId: box.id, title: "nested", nowMs: BASE }),
    )
    expect(result.existing).toBe(false)
    expect(db.getTask(result.task.id)?.status).toBe("claimed")

    // An outer rollback must also undo a savepointed inner claim.
    expect(() =>
      db.withImmediateTransaction(() => {
        db.claimTask({ boxId: box.id, title: "undone", claimKey: "rollme", mode: "readonly", nowMs: BASE })
        throw new Error("nope")
      }),
    ).toThrow("nope")
    expect(db.getTaskByClaimKey("rollme")).toBeNull()
  })
})

describe("shell lifecycle", () => {
  test("bindShell binds only a live task and marks it running", () => {
    const db = openDb()
    const box = db.registerBox({ key: "w1", name: "w1", transport: "ssh" })
    const live = db.claimTask({ boxId: box.id, title: "live", graceSec: 30, nowMs: BASE })
    const done = db.claimTask({ boxId: box.id, title: "done", mode: "readonly", nowMs: BASE })
    db.releaseTask(done.task.id, { status: "done", nowMs: BASE + 1 })

    const bound = db.bindShell(live.task.id, "shell_1", BASE + 2_000)
    expect(bound?.id).toBe(live.task.id)
    expect(bound?.shell_id).toBe("shell_1")
    expect(bound?.status).toBe("running")
    expect(bound?.has_run_shell).toBe(1)
    expect(bound?.heartbeat_at_ms).toBe(BASE + 2_000)
    expect(bound?.last_progress_at_ms).toBe(BASE + 2_000)
    expect(bound?.hung_since_ms).toBeNull()
    // Binding alone never moves the lease; recordShellStart does.
    expect(bound?.lease_expires_at_ms).toBe(BASE + 30_000)

    expect(db.bindShell(done.task.id, "shell_late", BASE + 2_000)).toBeNull()
    expect(db.getTask(done.task.id)?.shell_id).toBeNull()
    expect(db.bindShell("tsk_nope", "shell_missing", BASE + 2_000)).toBeNull()
  })

  test("recordShellStart, recordShellExit and recordActivity move the grace window", () => {
    const db = openDb()
    const box = db.registerBox({ key: "w1", name: "w1", transport: "ssh" })
    const claimed = db.claimTask({ boxId: box.id, title: "t", graceSec: 45, nowMs: BASE })
    const id = claimed.task.id
    expect(claimed.task.grace_sec).toBe(45)

    // Starting a shell is fresh progress and clears any hung flag.
    db.setTaskHung(id, "quiet", BASE + 5_000)
    db.recordShellStart(id, BASE + 10_000)
    let task = db.getTask(id)
    expect(task?.status).toBe("running")
    expect(task?.has_run_shell).toBe(1)
    expect(task?.heartbeat_at_ms).toBe(BASE + 10_000)
    expect(task?.last_progress_at_ms).toBe(BASE + 10_000)
    expect(task?.hung_since_ms).toBeNull()
    expect(task?.hung_reason).toBeNull()
    expect(task?.lease_expires_at_ms).toBe(BASE + 10_000 + 45_000)

    // Exiting keeps the code and starts the same grace window.
    db.recordShellExit(id, 7, BASE + 20_000)
    task = db.getTask(id)
    expect(task?.last_exit_code).toBe(7)
    expect(task?.heartbeat_at_ms).toBe(BASE + 20_000)
    expect(task?.lease_expires_at_ms).toBe(BASE + 20_000 + 45_000)

    // Activity warms the lease without touching progress or a hung mark.
    db.setTaskHung(id, "still quiet", BASE + 21_000)
    db.recordActivity(id, BASE + 30_000)
    task = db.getTask(id)
    expect(task?.heartbeat_at_ms).toBe(BASE + 30_000)
    expect(task?.lease_expires_at_ms).toBe(BASE + 30_000 + 45_000)
    expect(task?.last_progress_at_ms).toBe(BASE + 10_000)
    expect(task?.hung_since_ms).toBe(BASE + 21_000)

    // A signal leaves no exit code.
    const signalled = db.claimTask({ boxId: box.id, title: "signal", mode: "readonly", nowMs: BASE })
    db.recordShellExit(signalled.task.id, null, BASE + 1_000)
    expect(db.getTask(signalled.task.id)?.last_exit_code).toBeNull()

    // Late activity never revives a terminal lease.
    const leaseBefore = task!.lease_expires_at_ms
    db.releaseTask(id, { status: "done", nowMs: BASE + 40_000 })
    db.recordActivity(id, BASE + 50_000)
    expect(db.getTask(id)?.lease_expires_at_ms).toBe(leaseBefore)
  })

  test("recordActivity warms only the named lease and falls back to the default grace", () => {
    const db = openDb()
    const box = db.registerBox({ key: "w1", name: "w1", transport: "ssh" })
    const first = db.claimTask({ boxId: box.id, title: "a", graceSec: 5, nowMs: BASE })
    const second = db.claimTask({
      boxId: box.id,
      title: "b",
      mode: "readonly",
      graceSec: 5,
      nowMs: BASE,
    })

    db.recordActivity(first.task.id, BASE + 4_000)
    expect(db.getTask(first.task.id)?.heartbeat_at_ms).toBe(BASE + 4_000)
    expect(db.getTask(first.task.id)?.lease_expires_at_ms).toBe(BASE + 9_000)
    expect(db.getTask(second.task.id)?.heartbeat_at_ms).toBe(BASE)
    expect(db.getTask(second.task.id)?.lease_expires_at_ms).toBe(BASE + 5_000)

    // A legacy lease stored no window: activity uses the default grace instead.
    const legacy = db.claimTask({ boxId: box.id, title: "legacy", mode: "readonly", nowMs: BASE })
    const raw = (db as unknown as { db: Database }).db
    raw.prepare("UPDATE _fleet_task SET grace_sec = NULL WHERE id = ?").run(legacy.task.id)
    expect(db.recordActivity(legacy.task.id, BASE + 1_000)).toBe(true)
    expect(db.getTask(legacy.task.id)?.lease_expires_at_ms).toBe(BASE + 1_000 + DEFAULT_GRACE_SEC * 1000)
  })

  test("recordActivity is monotonic and never mutates any terminal lease status", () => {
    const db = openDb()
    const box = db.registerBox({ key: "w1", name: "w1", transport: "ssh" })
    const live = db.claimTask({ boxId: box.id, title: "live", graceSec: 30, nowMs: BASE }).task
    expect(db.recordActivity(live.id, BASE + 10_000)).toBe(true)
    expect(db.recordActivity(live.id, BASE + 5_000)).toBe(false)
    expect(db.getTask(live.id)?.heartbeat_at_ms).toBe(BASE + 10_000)
    expect(db.getTask(live.id)?.lease_expires_at_ms).toBe(BASE + 40_000)
    // Equal timestamp is still accepted (same-millisecond start/end).
    expect(db.recordActivity(live.id, BASE + 10_000)).toBe(true)

    for (const status of ["done", "failed", "cancelled", "expired"] as const) {
      const task = db.claimTask({ boxId: box.id, title: status, mode: "readonly", graceSec: 30, nowMs: BASE }).task
      if (status === "expired") db.expireTask(task.id, BASE + 2_000, "expired")
      else db.releaseTask(task.id, { status, error: status === "failed" ? "boom" : null, nowMs: BASE + 2_000 })
      const snapshot = db.getTask(task.id)
      expect(db.recordActivity(task.id, BASE + 50_000)).toBe(false)
      expect(db.getTask(task.id)).toEqual(snapshot)
    }
  })
})

describe("telemetry", () => {
  test("minute rollups are gone: no table, no writes, no history", () => {
    const db = openDb()
    const box = db.registerBox({ key: "w1", name: "w1", transport: "ssh" })
    db.insertLoadSample(sample(box.id, BASE + 1_000))

    // Raw 15s samples are the only load history the store keeps now.
    expect(db.rollup1m(BASE, BASE + 120_000)).toBe(0)
    expect(db.getRollups(box.id, 0)).toEqual([])

    const raw = (db as unknown as { db: Database }).db
    const table = raw
      .query("SELECT name FROM sqlite_master WHERE type = 'table' AND name = '_fleet_load_1m'")
      .get()
    expect(table).toBeNull()
  })

  test("pruneTelemetry removes old raw and terminal task history by age", () => {
    const db = openDb()
    const now = 1_800_000_000_000
    const box = db.registerBox({ key: "w1", name: "w1", transport: "ssh" })

    const oldRaw = now - RAW_RETENTION_MS - 10_000
    const oldTaskAt = now - TASK_RETENTION_MS - 10_000
    db.insertLoadSample(sample(box.id, oldRaw))
    db.insertLoadSample(sample(box.id, now - 1_000))

    const oldTask = db.claimTask({ boxId: box.id, title: "old", claimKey: "old-claim", nowMs: oldTaskAt })
    db.releaseTask(oldTask.task.id, { status: "done", nowMs: oldTaskAt })
    const liveTask = db.claimTask({ boxId: box.id, title: "live", nowMs: now })

    const result = db.pruneTelemetry(now)
    expect(result).toEqual({ rawDeleted: 1, rollupDeleted: 0, tasksDeleted: 1 })

    expect(db.getTask(oldTask.task.id)).toBeNull()
    expect(db.getTask(liveTask.task.id)?.status).toBe("claimed")
    expect(db.getHistory(box.id, 10)).toHaveLength(1)
    expect(db.getHistory(box.id, 10)[0]?.at_ms).toBe(now - 1_000)
  })

  test("getHistory returns oldest-first and honours the limit", () => {
    const db = openDb()
    const box = db.registerBox({ key: "w1", name: "w1", transport: "ssh" })
    for (let i = 0; i < 5; i++) db.insertLoadSample(sample(box.id, BASE + i * 15_000))

    expect(db.getHistory(box.id, 3).map((row) => row.at_ms)).toEqual([
      BASE + 30_000,
      BASE + 45_000,
      BASE + 60_000,
    ])
    expect(db.getLatestSample(box.id)?.at_ms).toBe(BASE + 60_000)
  })
})

describe("checkouts", () => {
  test("replaceBoxCheckouts is authoritative and listCheckouts normalizes repos", () => {
    const db = openDb()
    const w1 = db.registerBox({ key: "w1", name: "w1", transport: "ssh" })
    const w2 = db.registerBox({ key: "w2", name: "w2", transport: "ssh" })

    db.replaceBoxCheckouts(
      w1.id,
      [
        checkout("/work/opencode", "https://github.com/AnomalyCo/OpenCode.git"),
        checkout("/work/headroom", "git@github.com:anomalyco/headroom.git"),
      ],
      BASE,
    )
    db.replaceBoxCheckouts(w2.id, [checkout("/srv/opencode", "anomalyco/opencode")], BASE)

    expect(db.listCheckouts()).toHaveLength(3)
    expect(db.getBox("w1")?.last_repo_scan_ms).toBe(BASE)

    // Filtering by any equivalent git URL/slug form must find both boxes.
    const byRepo = db.listCheckouts({ repo: "https://github.com/anomalyco/opencode" })
    expect(byRepo.map((row) => row.box_key)).toEqual(["w1", "w2"])
    expect(byRepo[0]?.repo_slug).toBe("anomalyco/opencode")
    expect(byRepo[0]?.box_name).toBe("w1")

    const byBox = db.listCheckouts({ boxKey: "w2" })
    expect(byBox).toHaveLength(1)
    expect(byBox[0]?.path).toBe("/srv/opencode")

    // Replacement drops checkouts the probe no longer sees.
    db.replaceBoxCheckouts(w1.id, [checkout("/work/opencode", "anomalyco/opencode")], BASE + 1_000)
    expect(db.listCheckouts({ boxKey: "w1" })).toHaveLength(1)
    expect(db.getBox("w1")?.last_repo_scan_ms).toBe(BASE + 1_000)

    // Upsert updates in place rather than adding a second row.
    db.upsertCheckout({ box_id: w1.id, ...checkout("/work/opencode", "anomalyco/opencode", { branch: "dev" }) })
    const updated = db.listCheckouts({ boxKey: "w1" })
    expect(updated).toHaveLength(1)
    expect(updated[0]?.branch).toBe("dev")
  })

  test("replaceBoxCheckouts preserves usage bookkeeping and ignores mid-GC paths", () => {
    const db = openDb()
    const box = db.registerBox({ key: "w1", name: "w1", transport: "ssh" })
    const primary = "/work/opencode"
    const worktree = "/work/zz_worktrees/opencode--tsk_a"
    const scan = (atMs: number) => [
      checkout(primary, "anomalyco/opencode", { checked_at_ms: atMs }),
      checkout(worktree, "anomalyco/opencode", { is_worktree: 1, checked_at_ms: atMs }),
    ]

    db.replaceBoxCheckouts(box.id, scan(BASE), BASE)
    expect(db.listCheckouts({ boxKey: "w1" }).map((row) => row.last_used_at_ms)).toEqual([null, null])

    // A claim touches the primary checkout; a later refresh must not erase that.
    db.claimTask({
      boxId: box.id,
      title: "use",
      ownerSession: "ses_1",
      nowMs: BASE + 1_000,
      repos: [
        {
          repoSlug: "anomalyco/opencode",
          checkoutPath: primary,
          targetCommit: null,
          targetBranch: null,
          mode: "exclusive",
        },
      ],
    })

    db.replaceBoxCheckouts(box.id, scan(BASE + 2_000), BASE + 2_000)
    const primaryRow = db.listCheckouts({ boxKey: "w1" }).find((row) => row.path === primary)
    expect(primaryRow?.last_used_at_ms).toBe(BASE + 1_000)
    expect(primaryRow?.owner_session).toBe("ses_1")
    expect(primaryRow?.checked_at_ms).toBe(BASE + 2_000)

    // A scan racing a GC delete must not resurrect the path it is removing,
    // and anything the scan no longer reports is pruned.
    db.replaceBoxCheckouts(
      box.id,
      [checkout(primary, "anomalyco/opencode"), checkout("/work/revived", "anomalyco/headroom")],
      BASE + 3_000,
      new Set(["/work/revived"]),
    )
    expect(db.listCheckouts({ boxKey: "w1" }).map((row) => row.path)).toEqual([primary])

    // Finishing the task marks the tree warm again instead of forgetting it.
    const active = db.listTasks({ boxKey: "w1", activeOnly: true })
    expect(active).toHaveLength(1)
    db.releaseTask(active[0]!.id, { status: "done", nowMs: BASE + 4_000 })
    expect(db.listCheckouts({ boxKey: "w1" })[0]?.last_used_at_ms).toBe(BASE + 4_000)
  })
})

describe("gc locks", () => {
  test("active locks, task ids and task metadata are scoped to one box", () => {
    const db = openDb()
    const w1 = db.registerBox({ key: "w1", name: "w1", transport: "ssh" })
    const w2 = db.registerBox({ key: "w2", name: "w2", transport: "ssh" })

    const claim = (boxId: number, checkoutPath: string) =>
      db.claimTask({
        boxId,
        title: "lock",
        nowMs: BASE,
        repos: [
          {
            repoSlug: "anomalyco/opencode",
            checkoutPath,
            targetCommit: null,
            targetBranch: null,
            mode: "exclusive",
          },
        ],
      })

    const onW1 = claim(w1.id, "/work/shared")
    claim(w2.id, "/work/other")

    // The same path can exist on another worker as a different tree; only the
    // box that owns the task may see it as locked.
    expect(db.getActiveLockedPaths(w1.id)).toEqual(new Set(["/work/shared"]))
    expect(db.getActiveLockedPaths(w2.id)).toEqual(new Set(["/work/other"]))
    expect(db.getActiveLockedPaths(w2.id).has("/work/shared")).toBe(false)

    expect(db.getActiveTaskIds(w1.id)).toEqual(new Set([onW1.task.id]))
    expect(db.getLastTaskMetaForPaths(w1.id).get("/work/shared")).toEqual({
      taskId: onW1.task.id,
      targetCommit: null,
      status: "claimed",
      endedAtMs: null,
    })
    expect(db.getLastTaskMetaForPaths(w1.id).has("/work/other")).toBe(false)

    db.releaseTask(onW1.task.id, { status: "done", nowMs: BASE + 1_000 })
    expect(db.getActiveLockedPaths(w1.id)).toEqual(new Set())
    expect(db.getActiveTaskIds(w1.id)).toEqual(new Set())
    expect(db.getLastTaskMetaForPaths(w1.id).get("/work/shared")).toMatchObject({
      status: "done",
      endedAtMs: BASE + 1_000,
    })
  })
})

describe("snapshot", () => {
  test("derives status per box and returns oldest-first history", () => {
    const db = openDb()
    const online = db.registerBox({ key: "w1", name: "online", transport: "ssh" })
    const stale = db.registerBox({ key: "w2", name: "stale", transport: "ssh" })
    const never = db.registerBox({ key: "w3", name: "never", transport: "ssh" })
    const disabled = db.registerBox({ key: "w4", name: "disabled", transport: "ssh" })

    db.insertLoadSample(sample(online.id, BASE - 20_000))
    db.insertLoadSample(sample(online.id, BASE - 5_000))
    db.insertLoadSample(sample(stale.id, BASE - STALE_AFTER_MS - 5_000))
    db.insertLoadSample(sample(disabled.id, BASE - 1_000))
    db.setBoxState("w4", "disabled", BASE)
    db.updateBoxDiscovery(
      "w1",
      { connection_type: "ssh", connection_path: "w1.example", connection_rtt_ms: 12 },
      BASE,
    )

    const active = db.claimTask({ boxId: online.id, title: "active", nowMs: BASE - 1_000 })
    const done = db.claimTask({ boxId: online.id, title: "done", mode: "readonly", nowMs: BASE - 1_000 })
    db.releaseTask(done.task.id, { nowMs: BASE })
    db.replaceBoxCheckouts(online.id, [checkout("/work/opencode", "anomalyco/opencode")], BASE)

    const snap = db.getSnapshot({
      serverHostname: "test-host",
      polling: true,
      lastPollAtMs: BASE,
      nowMs: BASE,
      historyLimit: 10,
    })

    expect(snap.db_path).toBe(":memory:")
    expect(snap.server_hostname).toBe("test-host")
    expect(snap.generated_at_ms).toBe(BASE)
    expect(snap.interval_ms).toBe(TIER_A_INTERVAL_MS)
    expect(snap.polling).toBe(true)

    const byKey = new Map(snap.boxes.map((box) => [box.key, box]))
    expect(byKey.get("w1")?.status).toBe("online")
    expect(byKey.get("w2")?.status).toBe("stale")
    expect(byKey.get("w3")?.status).toBe("offline")
    expect(byKey.get("w4")?.status).toBe("disabled")

    const w1 = byKey.get("w1")
    expect(w1).toBeDefined()
    expect(w1?.is_master).toBe(false)
    expect(w1?.history.map((row) => row.at_ms)).toEqual([BASE - 20_000, BASE - 5_000])
    expect(w1?.latest?.at_ms).toBe(BASE - 5_000)
    expect(w1?.active_tasks.map((task) => task.id)).toEqual([active.task.id])
    expect(w1?.checkouts).toHaveLength(1)
    expect(w1?.connection).toEqual({ type: "ssh", path: "w1.example", rtt_ms: 12 })
    expect(w1?.max_slots).toBeGreaterThanOrEqual(1)

    expect(byKey.get("w3")?.latest).toBeNull()
    expect(byKey.get("w3")?.history).toHaveLength(0)
    expect(byKey.get("w3")?.connection).toBeNull()
    expect(never.last_seen_ms).toBeNull()
  })
})

describe("file database", () => {
  test("creates a private directory and file, and enables WAL", () => {
    const dir = mkdtempSync(path.join(tmpdir(), "fleet-db-"))
    const dbPath = path.join(dir, "nested", "fleet.db")
    const db = FleetDb.open(dbPath)

    try {
      expect(db.path).toBe(dbPath)
      db.registerBox({ key: "w1", name: "w1", transport: "ssh" })

      expect(statSync(path.dirname(dbPath)).mode & 0o777).toBe(0o700)
      expect(statSync(dbPath).mode & 0o777).toBe(0o600)

      // Reach into the connection only to assert the pragmas/schema marker.
      const raw = (db as unknown as { db: Database }).db
      const journal = raw.query("PRAGMA journal_mode").get() as { journal_mode: string }
      expect(journal.journal_mode).toBe("wal")
      const foreignKeys = raw.query("PRAGMA foreign_keys").get() as { foreign_keys: number }
      expect(foreignKeys.foreign_keys).toBe(1)
      const version = raw
        .query("SELECT value FROM _fleet_meta WHERE key = 'schema_version'")
        .get() as { value: string }
      expect(version.value).toBe("1")
    } finally {
      db.close()
      rmSync(dir, { recursive: true, force: true })
    }
  })

  test("adds later columns to a database created by an older build", () => {
    const dir = mkdtempSync(path.join(tmpdir(), "fleet-migrate-"))
    const dbPath = path.join(dir, "fleet.db")

    // The pre-GC schema: no gc_enabled on boxes, no last_used_at_ms on checkouts.
    const old = new Database(dbPath, { create: true })
    old.exec(`
      CREATE TABLE _fleet_box (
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
        worker_version TEXT,
        connection_type TEXT,
        connection_path TEXT,
        connection_rtt_ms REAL,
        last_seen_ms INTEGER,
        last_repo_scan_ms INTEGER,
        last_error TEXT,
        notes TEXT,
        created_at_ms INTEGER NOT NULL,
        updated_at_ms INTEGER NOT NULL,
        CHECK (NOT (key = 'local' AND is_master = 0)),
        CHECK (NOT (transport = 'local' AND is_master = 0))
      );

      CREATE TABLE _fleet_checkout (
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
        checked_at_ms INTEGER NOT NULL,
        PRIMARY KEY (box_id, path)
      ) WITHOUT ROWID;

      CREATE TABLE _fleet_task (
        id TEXT PRIMARY KEY,
        claim_key TEXT UNIQUE,
        box_id INTEGER NOT NULL REFERENCES _fleet_box(id) ON DELETE CASCADE,
        title TEXT NOT NULL,
        kind TEXT,
        owner_session TEXT,
        owner_agent TEXT,
        shell_id TEXT,
        mode TEXT NOT NULL DEFAULT 'exclusive',
        est_ram_bytes INTEGER NOT NULL DEFAULT 0,
        est_cores REAL NOT NULL DEFAULT 1,
        status TEXT NOT NULL DEFAULT 'claimed',
        fence INTEGER NOT NULL DEFAULT 1,
        created_at_ms INTEGER NOT NULL,
        heartbeat_at_ms INTEGER NOT NULL,
        lease_expires_at_ms INTEGER NOT NULL,
        ended_at_ms INTEGER,
        error TEXT
      );

      INSERT INTO _fleet_box (key, name, transport, created_at_ms, updated_at_ms)
        VALUES ('w1', 'w1', 'ssh', 1, 1);
      INSERT INTO _fleet_checkout (box_id, path, repo_slug, checked_at_ms)
        VALUES (1, '/work/opencode', 'anomalyco/opencode', 1);
      INSERT INTO _fleet_task (id, box_id, title, status, created_at_ms, heartbeat_at_ms, lease_expires_at_ms)
        VALUES ('tsk_legacy', 1, 'old', 'done', 1, 1, 1);
    `)
    old.close()

    const db = FleetDb.open(dbPath)
    try {
      const raw = (db as unknown as { db: Database }).db
      const columns = (table: string) =>
        (raw.query(`PRAGMA table_info(${table})`).all() as { name: string }[]).map((row) => row.name)
      expect(columns("_fleet_box")).toContain("gc_enabled")
      expect(columns("_fleet_box")).toContain("home_dir")
      expect(columns("_fleet_checkout")).toContain("last_used_at_ms")
      expect(columns("_fleet_box")).toContain("needs_clean")
      expect(columns("_fleet_box")).toContain("dirty_reason")
      expect(columns("_fleet_task")).toContain("last_output_size")
      expect(columns("_fleet_task")).toContain("last_progress_at_ms")
      expect(columns("_fleet_task")).toContain("hung_since_ms")
      expect(columns("_fleet_task")).toContain("hung_reason")
      expect(columns("_fleet_task")).toContain("grace_sec")
      expect(columns("_fleet_task")).toContain("has_run_shell")
      expect(columns("_fleet_task")).toContain("last_exit_code")
      expect(columns("_fleet_queue_wait")).toEqual([
        "id",
        "size",
        "pinned",
        "outcome",
        "enqueued_at_ms",
        "ended_at_ms",
        "waited_ms",
      ])

      // Pre-existing rows read back as auto / never used / unknown home.
      expect(db.getBox("w1")?.gc_enabled).toBeNull()
      expect(db.getBox("w1")?.needs_clean).toBe(0)
      expect(db.getBox("w1")?.dirty_reason).toBeNull()
      expect(db.listCheckouts({ boxKey: "w1" })[0]?.last_used_at_ms).toBeNull()
      expect(db.getBox("w1")?.home_dir).toBeNull()
      const legacyTask = db.getTask("tsk_legacy")
      expect(legacyTask?.last_output_size).toBeNull()
      expect(legacyTask?.last_progress_at_ms).toBeNull()
      expect(legacyTask?.hung_since_ms).toBeNull()
      expect(legacyTask?.hung_reason).toBeNull()
      // A lease from the old rules has no grace window and never ran a shell.
      expect(legacyTask?.grace_sec).toBeNull()
      expect(legacyTask?.has_run_shell).toBe(0)
      expect(legacyTask?.last_exit_code).toBeNull()

      // The one-exclusive-per-box index is created for an upgraded database.
      const index = raw
        .query("SELECT sql FROM sqlite_master WHERE type = 'index' AND name = 'idx_fleet_one_excl_per_box'")
        .get() as { sql: string } | null
      expect(index?.sql).toContain("WHERE mode = 'exclusive'")
      expect(index?.sql).toContain("status IN ('claimed', 'running')")

      // The added columns are writable through the normal API.
      db.registerBox({ key: "w1", name: "w1", transport: "ssh", gc_enabled: true }, BASE)
      expect(db.getBox("w1")?.gc_enabled).toBe(1)
      db.updateBoxDiscovery("w1", { home_dir: "/home/worker" }, BASE + 1)
      expect(db.getBox("w1")?.home_dir).toBe("/home/worker")

      const fresh = db.claimTask({ boxId: db.getBox("w1")!.id, title: "fresh", graceSec: 90, nowMs: BASE })
      expect(db.getTask(fresh.task.id)?.grace_sec).toBe(90)
      expect(db.getTask(fresh.task.id)?.has_run_shell).toBe(0)
      db.recordShellExit(fresh.task.id, 3, BASE + 2)
      expect(db.getTask(fresh.task.id)?.last_exit_code).toBe(3)
      db.recordShellStart(fresh.task.id, BASE + 3)
      expect(db.getTask(fresh.task.id)?.has_run_shell).toBe(1)
      expect(db.getTask(fresh.task.id)?.lease_expires_at_ms).toBe(BASE + 3 + 90_000)
    } finally {
      db.close()
    }

    // Reopening re-runs the migration probe without failing on existing columns.
    const reopened = FleetDb.open(dbPath)
    try {
      expect(reopened.getBox("w1")?.gc_enabled).toBe(1)
      expect(reopened.getBox("w1")?.home_dir).toBe("/home/worker")
    } finally {
      reopened.close()
      rmSync(dir, { recursive: true, force: true })
    }
  })

  test("opening a database with overlapping exclusive claims does not crash", () => {
    const dir = mkdtempSync(path.join(tmpdir(), "fleet-legacy-dup-"))
    const dbPath = path.join(dir, "fleet.db")

    const first = FleetDb.open(dbPath)
    const box = first.registerBox({ key: "w1", name: "w1", transport: "ssh" }, BASE)
    first.claimTask({ boxId: box.id, title: "a", nowMs: BASE })

    // Reproduce an older build's state: no guard, two overlapping exclusive
    // claims on one box.
    const raw = (first as unknown as { db: Database }).db
    raw.exec("DROP INDEX idx_fleet_one_excl_per_box")
    raw
      .prepare(
        `INSERT INTO _fleet_task (
           id, box_id, title, mode, est_ram_bytes, est_cores, status, fence,
           created_at_ms, heartbeat_at_ms, lease_expires_at_ms
         ) VALUES (?,?,?,?,?,?,?,?,?,?,?)`,
      )
      .run("tsk_dup", box.id, "b", "exclusive", 0, 1, "running", 2, BASE, BASE, BASE + DEFAULT_GRACE_SEC * 1000)
    first.close()

    // Startup tolerates the duplicates; the ranker stays the last line of
    // defence until the box is cleaned.
    const reopened = FleetDb.open(dbPath)
    try {
      expect(reopened.listTasks({ boxKey: "w1", activeOnly: true })).toHaveLength(2)
      const index = (reopened as unknown as { db: Database }).db
        .query("SELECT name FROM sqlite_master WHERE type = 'index' AND name = 'idx_fleet_one_excl_per_box'")
        .get()
      expect(index).toBeNull()
    } finally {
      reopened.close()
      rmSync(dir, { recursive: true, force: true })
    }
  })
})

describe("exclusive task invariant", () => {
  test("rejects a second active exclusive task on one box, even from another session", () => {
    const db = openDb()
    const box = db.registerBox({ key: "w1", name: "w1", transport: "ssh" })
    const first = db.claimTask({ boxId: box.id, title: "a", ownerSession: "ses_1", nowMs: BASE })
    expect(first.task.mode).toBe("exclusive")

    expect(() =>
      db.claimTask({ boxId: box.id, title: "b", ownerSession: "ses_2", nowMs: BASE + 1 }),
    ).toThrow(/UNIQUE constraint failed/)

    // A readonly task may share the box with the exclusive owner.
    const reader = db.claimTask({
      boxId: box.id,
      title: "read",
      ownerSession: "ses_2",
      mode: "readonly",
      nowMs: BASE + 2,
    })
    expect(reader.task.mode).toBe("readonly")
    expect(db.listTasks({ boxKey: "w1", activeOnly: true })).toHaveLength(2)

    // Releasing the exclusive owner frees the slot for a new exclusive task.
    db.releaseTask(first.task.id, { status: "done", nowMs: BASE + 3 })
    const next = db.claimTask({ boxId: box.id, title: "c", ownerSession: "ses_2", nowMs: BASE + 4 })
    expect(next.task.mode).toBe("exclusive")
    expect(next.existing).toBe(false)
  })
})

describe("grace defaults", () => {
  test("the grace window is 15 minutes", () => {
    expect(DEFAULT_GRACE_SEC).toBe(900)
  })
})

describe("clean state", () => {
  test("expireTask expires one task and flags its box until cleared", () => {
    const db = openDb()
    const box = db.registerBox({ key: "w1", name: "w1", transport: "ssh" })
    const claimed = db.claimTask({
      boxId: box.id,
      title: "leak",
      nowMs: BASE,
      repos: [
        {
          repoSlug: "anomalyco/opencode",
          checkoutPath: "/work/opencode",
          targetCommit: null,
          targetBranch: null,
          mode: "exclusive",
        },
      ],
    })

    expect(db.getBox("w1")?.needs_clean).toBe(0)
    expect(db.getBox("w1")?.dirty_reason).toBeNull()

    const expired = db.expireTask(claimed.task.id, BASE + 1_000)
    expect(expired?.status).toBe("expired")
    expect(expired?.ended_at_ms).toBe(BASE + 1_000)
    expect(expired?.repos[0]?.active_lock).toBe(0)

    expect(db.getBox("w1")?.needs_clean).toBe(1)
    expect(db.getBox("w1")?.dirty_reason).toBe(`expired task ${claimed.task.id}`)
    expect(db.listTasks({ activeOnly: true })).toHaveLength(0)

    const snap = db.getSnapshot({
      serverHostname: "test-host",
      polling: false,
      lastPollAtMs: null,
      nowMs: BASE + 1_000,
    })
    expect(snap.boxes[0]?.needs_clean).toBe(true)
    expect(snap.boxes[0]?.dirty_reason).toBe(`expired task ${claimed.task.id}`)

    db.clearBoxNeedsClean(box.id, BASE + 2_000)
    expect(db.getBox("w1")?.needs_clean).toBe(0)
    expect(db.getBox("w1")?.dirty_reason).toBeNull()

    // Expiring an already-terminal task changes nothing.
    expect(db.expireTask(claimed.task.id, BASE + 3_000)?.status).toBe("expired")
    expect(db.getBox("w1")?.needs_clean).toBe(0)
  })

  test("expireStaleTasks leaves a shell-bound task to the smart reaper", () => {
    const db = openDb()
    const boundBox = db.registerBox({ key: "w1", name: "w1", transport: "ssh" })
    const orphanBox = db.registerBox({ key: "w2", name: "w2", transport: "ssh" })

    const bound = db.claimTask({ boxId: boundBox.id, title: "bound", graceSec: 5, nowMs: BASE })
    db.bindShell(bound.task.id, "shell_1", BASE)
    const orphan = db.claimTask({ boxId: orphanBox.id, title: "orphan", graceSec: 5, nowMs: BASE })

    // Both leases are long overdue: only the one without a shell is expired.
    const now = BASE + DEFAULT_GRACE_SEC * 1000 + 60_000
    const expired = db.expireStaleTasks(now)
    expect(expired.map((task) => task.id)).toEqual([orphan.task.id])
    expect(db.getTask(bound.task.id)?.status).toBe("running")
    expect(db.getTask(bound.task.id)?.shell_id).toBe("shell_1")
    expect(db.getTask(bound.task.id)?.has_run_shell).toBe(1)
    expect(db.getBox("w1")?.needs_clean).toBe(0)
    expect(db.getBox("w2")?.needs_clean).toBe(1)
  })
})

describe("task liveness", () => {
  test("hung is sticky on a silent renew and cleared by new output", () => {
    const db = openDb()
    const box = db.registerBox({ key: "w1", name: "w1", transport: "ssh" })
    const claimed = db.claimTask({ boxId: box.id, title: "t", graceSec: 60, nowMs: BASE })
    const id = claimed.task.id

    // A fresh claim starts with an empty progress/hung record.
    expect(db.getTask(id)?.last_output_size).toBe(0)
    expect(db.getTask(id)?.last_progress_at_ms).toBe(BASE)
    expect(db.getTask(id)?.hung_since_ms).toBeNull()
    expect(db.getTask(id)?.hung_reason).toBeNull()
    expect(db.getTask(id)?.lease_expires_at_ms).toBe(BASE + 60_000)

    db.setTaskHung(id, "no output", BASE + 1_000)
    const hung = db.getTask(id)
    expect(hung?.status).toBe("claimed")
    expect(hung?.hung_since_ms).toBe(BASE + 1_000)
    expect(hung?.hung_reason).toBe("no output")
    // Being hung must not shorten the lease.
    expect(hung?.lease_expires_at_ms).toBe(BASE + 60_000)

    // The first hung timestamp is kept; the reason tracks the latest report.
    db.setTaskHung(id, "still silent", BASE + 2_000)
    expect(db.getTask(id)?.hung_since_ms).toBe(BASE + 1_000)
    expect(db.getTask(id)?.hung_reason).toBe("still silent")

    // A busy but silent shell renews the lease without clearing hung.
    db.renewTaskLease(id, BASE + 3_000, 60)
    const renewed = db.getTask(id)
    expect(renewed?.hung_since_ms).toBe(BASE + 1_000)
    expect(renewed?.last_progress_at_ms).toBe(BASE)
    expect(renewed?.heartbeat_at_ms).toBe(BASE + 3_000)
    expect(renewed?.lease_expires_at_ms).toBe(BASE + 63_000)

    // New output records progress, clears hung and extends the lease.
    db.updateTaskProgress(id, 4_096, BASE + 4_000, 60)
    const progress = db.getTask(id)
    expect(progress?.last_output_size).toBe(4_096)
    expect(progress?.last_progress_at_ms).toBe(BASE + 4_000)
    expect(progress?.hung_since_ms).toBeNull()
    expect(progress?.hung_reason).toBeNull()
    expect(progress?.heartbeat_at_ms).toBe(BASE + 4_000)
    expect(progress?.lease_expires_at_ms).toBe(BASE + 64_000)
  })
})

describe("sizing stats and trailing idle preservation", () => {
  const GIB = 1024 * 1024 * 1024

  test("releaseTask preserves heartbeat_at_ms for manual picks and updates it for bound runs", () => {
    const db = openDb()
    const box = db.registerBox({ key: "worker-1", transport: "paired", cores: 4, ram_bytes: 8 * GIB }, BASE)

    const pick = db.claimTask({ boxId: box.id, title: "manual", nowMs: BASE }).task
    db.recordShellStart(pick.id, BASE + 5_000)
    db.recordShellExit(pick.id, 0, BASE + 25_000)
    const releasedPick = db.releaseTask(pick.id, { status: "done", nowMs: BASE + 925_000 })
    expect(releasedPick?.heartbeat_at_ms).toBe(BASE + 25_000)
    expect(releasedPick?.ended_at_ms).toBe(BASE + 925_000)

    const run = db.claimTask({ boxId: box.id, title: "single", nowMs: BASE + 1_000_000 }).task
    db.bindShell(run.id, "sh_1", BASE + 1_000_100)
    const releasedRun = db.releaseTask(run.id, { status: "done", nowMs: BASE + 1_003_000 })
    expect(releasedRun?.heartbeat_at_ms).toBe(BASE + 1_003_000)
    expect(releasedRun?.ended_at_ms).toBe(BASE + 1_003_000)
  })

  test("getSizingStats returns empty defaults and clamps windowMs", () => {
    const db = openDb()
    const empty = db.getSizingStats({ nowMs: BASE })
    expect(empty.window_ms).toBe(DEFAULT_STATS_WINDOW_MS)
    expect(empty.queue).toEqual({
      count: 0,
      granted: 0,
      timed_out: 0,
      cancelled: 0,
      stopped: 0,
      pinned: 0,
      total_ms: 0,
      avg_ms: null,
      p50_ms: null,
      p95_ms: null,
      max_ms: null,
      unpinned_avg_ms: null,
      unpinned_max_ms: null,
      current_count: 0,
      current_max_ms: null,
    })
    expect(empty.claims.ended).toBe(0)
    expect(empty.claims.claimed_sec_avg).toBeNull()
    expect(empty.claims.claimed_sec_p50).toBeNull()
    expect(empty.claims.claimed_sec_p95).toBeNull()
    expect(empty.claims.claimed_sec_max).toBeNull()
    expect(empty.claims.pick_idle_tail_sec_avg).toBeNull()
    expect(empty.claims.idle_tail_sec_max).toBeNull()
    expect(empty.claims.active_idle_sec_max).toBeNull()
    expect(empty.by_size.small.workers).toBe(0)
    expect(empty.by_size.large.workers).toBe(0)

    expect(db.getSizingStats({ nowMs: BASE, windowMs: TASK_RETENTION_MS * 10 }).window_ms).toBe(TASK_RETENTION_MS)
    expect(db.getSizingStats({ nowMs: BASE, windowMs: -500 }).window_ms).toBe(0)
    expect(db.getSizingStats({ nowMs: BASE, windowMs: Number.NaN }).window_ms).toBe(DEFAULT_STATS_WINDOW_MS)
  })

  test("summarizes queue waits by outcome, pin, percentile, size, and window, and prunes old rows", () => {
    const db = openDb()
    const now = 1_800_000_000_000
    const hour = 3_600_000

    // Outside the 1h window (and older than retention for the first one).
    db.recordQueueWait({
      size: "small",
      outcome: "granted",
      enqueuedAtMs: now - TASK_RETENTION_MS - 20_000,
      endedAtMs: now - TASK_RETENTION_MS - 10_000,
      waitedMs: 10_000,
    })
    db.recordQueueWait({
      size: "large",
      outcome: "timeout",
      enqueuedAtMs: now - 2 * hour - 300_000,
      endedAtMs: now - 2 * hour,
      waitedMs: 300_000,
    })

    // Inside the 1h window: 3 small (one pinned), 1 large.
    db.recordQueueWait({
      size: "small",
      outcome: "granted",
      enqueuedAtMs: now - 10_000,
      endedAtMs: now - 8_000,
      waitedMs: 2_000,
    })
    db.recordQueueWait({
      size: "small",
      pinned: true,
      outcome: "timeout",
      enqueuedAtMs: now - 70_000,
      endedAtMs: now - 10_000,
      waitedMs: 60_000,
    })
    db.recordQueueWait({
      size: "small",
      outcome: "cancelled",
      enqueuedAtMs: now - 9_000,
      endedAtMs: now - 5_000,
      waitedMs: 4_000,
    })
    db.recordQueueWait({
      size: "large",
      outcome: "stopped",
      enqueuedAtMs: now - 12_000,
      endedAtMs: now - 2_000,
      waitedMs: 10_000,
    })

    const stats = db.getSizingStats({
      nowMs: now,
      windowMs: hour,
      waitQueue: [
        { size: "small", waited_ms: 1_500 },
        { size: "large", waited_ms: 9_000 },
        { size: "large", waited_ms: 3_000 },
      ],
    })

    expect(stats.queue).toEqual({
      count: 4,
      granted: 1,
      timed_out: 1,
      cancelled: 1,
      stopped: 1,
      pinned: 1,
      total_ms: 76_000,
      avg_ms: 19_000,
      p50_ms: 4_000,
      p95_ms: 60_000,
      max_ms: 60_000,
      unpinned_avg_ms: Math.round(16_000 / 3),
      unpinned_max_ms: 10_000,
      current_count: 3,
      current_max_ms: 9_000,
    })
    expect(stats.by_size.small.queue.count).toBe(3)
    expect(stats.by_size.small.queue.pinned).toBe(1)
    expect(stats.by_size.small.queue.unpinned_avg_ms).toBe(3_000)
    expect(stats.by_size.small.queue.unpinned_max_ms).toBe(4_000)
    expect(stats.by_size.small.queue.current_count).toBe(1)
    expect(stats.by_size.small.queue.current_max_ms).toBe(1_500)
    expect(stats.by_size.large.queue.count).toBe(1)
    expect(stats.by_size.large.queue.stopped).toBe(1)
    expect(stats.by_size.large.queue.current_count).toBe(2)
    expect(stats.by_size.large.queue.current_max_ms).toBe(9_000)

    // windowMs = 0 keeps live queue counts and omits settled history.
    const liveOnly = db.getSizingStats({
      nowMs: now,
      windowMs: 0,
      waitQueue: [{ size: "large", waited_ms: 5_000 }],
    })
    expect(liveOnly.queue.count).toBe(0)
    expect(liveOnly.queue.current_count).toBe(1)
    expect(liveOnly.queue.current_max_ms).toBe(5_000)

    // Nearest-rank p50/p95 across 20 values (1..20 seconds).
    const db20 = openDb()
    for (let i = 1; i <= 20; i++) {
      db20.recordQueueWait({
        size: "large",
        outcome: "granted",
        enqueuedAtMs: now - i * 1_000,
        endedAtMs: now - 100,
        waitedMs: i * 1_000,
      })
    }
    const s20 = db20.getSizingStats({ nowMs: now, windowMs: hour })
    expect(s20.queue.p50_ms).toBe(10_000)
    expect(s20.queue.p95_ms).toBe(19_000)
    expect(s20.queue.max_ms).toBe(20_000)

    // Pruning drops expired queue waits without altering the return shape.
    expect(db.pruneTelemetry(now)).toEqual({ rawDeleted: 0, rollupDeleted: 0, tasksDeleted: 0 })
    const raw = (db as unknown as { db: Database }).db
    const remaining = raw.query("SELECT COUNT(*) AS n FROM _fleet_queue_wait").get() as { n: number }
    expect(remaining.n).toBe(5)
  })

  test("summarizes claim durations, trailing idle, window clipping, and worker counts by size", () => {
    const db = openDb()
    const now = 1_800_000_000_000
    const windowMs = 3_600_000 // 1 hour
    const since = now - windowMs

    // Master, monitor, draining, stale, dirty, and healthy workers.
    db.registerBox({ key: "local", transport: "local", role: "master", is_master: true, cores: 16, ram_bytes: 64 * GIB }, now)
    db.updateBoxDiscovery("local", { last_seen_ms: now }, now)
    const monitor = db.registerBox({ key: "mon-1", transport: "ssh", role: "monitor", cores: 4, ram_bytes: 8 * GIB }, now)
    db.updateBoxDiscovery(monitor.key, { last_seen_ms: now }, now)
    const draining = db.registerBox({ key: "drain-1", transport: "ssh", state: "draining", cores: 4, ram_bytes: 8 * GIB }, now)
    db.updateBoxDiscovery(draining.key, { last_seen_ms: now }, now)

    const small1 = db.registerBox({ key: "small1", transport: "paired", cores: 4, ram_bytes: 8 * GIB }, now)
    db.updateBoxDiscovery(small1.key, { last_seen_ms: now }, now)
    const smallStale = db.registerBox({ key: "small2", transport: "paired", cores: 4, ram_bytes: 8 * GIB }, now)
    db.updateBoxDiscovery(smallStale.key, { last_seen_ms: now - STALE_AFTER_MS - 1_000 }, now)

    const large1 = db.registerBox({ key: "large1", transport: "paired", cores: 8, ram_bytes: 16 * GIB }, now)
    db.updateBoxDiscovery(large1.key, { last_seen_ms: now }, now)
    const largeDirty = db.registerBox({ key: "large2", transport: "paired", cores: 8, ram_bytes: 16 * GIB }, now)
    db.updateBoxDiscovery(largeDirty.key, { last_seen_ms: now }, now)
    db.markBoxNeedsClean(largeDirty.id, "pending sweep", now)
    const largeFree = db.registerBox({ key: "large3", transport: "paired", cores: 8, ram_bytes: 16 * GIB }, now)
    db.updateBoxDiscovery(largeFree.key, { last_seen_ms: now }, now)

    // 1) small1: manual pick spanning window start (started 600s before since,
    //    shell exited 300s before since, released 600s after since -> 1200s total,
    //    900s trailing idle >= DEFAULT_GRACE_SEC -> grace_ended_count).
    const p1 = db.claimTask({ boxId: small1.id, title: "forgot release", nowMs: since - 600_000 }).task
    db.recordShellStart(p1.id, since - 500_000)
    db.recordShellExit(p1.id, 0, since - 300_000)
    db.releaseTask(p1.id, { status: "done", nowMs: since + 600_000 })

    // 2) small1: boxes.run (100s, 0 trailing idle).
    const r1 = db.claimTask({ boxId: small1.id, title: "run job", nowMs: since + 700_000 }).task
    db.bindShell(r1.id, "sh_run", since + 700_000)
    db.releaseTask(r1.id, { status: "done", nowMs: since + 800_000 })

    // 3) small1: readonly manual pick released promptly (40s total, 10s idle tail);
    //    must NOT count toward exclusive_*_in_window.
    const ro = db.claimTask({ boxId: small1.id, title: "ro", mode: "readonly", nowMs: since + 900_000 }).task
    db.recordShellStart(ro.id, since + 910_000)
    db.recordShellExit(ro.id, 0, since + 930_000)
    db.releaseTask(ro.id, { status: "done", nowMs: since + 940_000 })

    // 4) small1: manual pick with grace_sec = 0 released immediately -> not grace_ended.
    const pZero = db.claimTask({ boxId: small1.id, title: "zero grace", graceSec: 0, nowMs: since + 1_000_000 }).task
    db.releaseTask(pZero.id, { status: "cancelled", nowMs: since + 1_000_000 })

    // 5) small1: unused manual pick expired after 900s.
    const pExp = db.claimTask({ boxId: small1.id, title: "unused", nowMs: since + 1_100_000 }).task
    db.expireTask(pExp.id, since + 2_000_000, "idle past grace")
    db.clearBoxNeedsClean(small1.id, since + 2_000_000)

    // 6) small1: active exclusive manual pick (started 300s ago, idle 120s).
    const pActiveIdle = db.claimTask({ boxId: small1.id, title: "active idle", nowMs: now - 300_000 }).task
    db.recordShellStart(pActiveIdle.id, now - 250_000)
    db.recordShellExit(pActiveIdle.id, 0, now - 120_000)

    // 7) large1: active exclusive manual pick currently running a tracked shell (0 idle).
    const pActiveBusy = db.claimTask({ boxId: large1.id, title: "active busy", nowMs: now - 200_000 }).task
    db.recordShellStart(pActiveBusy.id, now - 180_000)

    // 8) large1: finished task outside the window (ignored).
    const old = db.claimTask({ boxId: large1.id, title: "old", mode: "readonly", nowMs: since - 500_000 }).task
    db.releaseTask(old.id, { status: "done", nowMs: since - 1_000 })

    const stats = db.getSizingStats({
      nowMs: now,
      windowMs,
      activeShellTaskIds: new Set([pActiveBusy.id]),
    })

    // Worker counts exclude master, monitor, and draining.
    expect(stats.by_size.small.workers).toBe(2)
    expect(stats.by_size.small.online_workers).toBe(1)
    expect(stats.by_size.small.free_workers).toBe(0) // small1 holds pActiveIdle
    expect(stats.by_size.large.workers).toBe(3)
    expect(stats.by_size.large.online_workers).toBe(3)
    expect(stats.by_size.large.free_workers).toBe(1) // large1 busy, large2 needs_clean, large3 free

    // Small finished: durations [0, 40, 100, 900, 1200] -> total 2240, avg 448, p50 100, p95 1200, max 1200.
    // Manual picks: p1 (900s idle), ro (10s idle), pZero (0s idle), pExp (900s idle) -> total 1810, avg 453, max 900.
    // Exclusive in window: p1 (600s clipped, 600s idle clipped) + r1 (100s, 0) + pZero (0, 0) + pExp (900s, 900s) + pActiveIdle (300s, 120s) = 1900s claimed, 1620s idle.
    const sc = stats.by_size.small.claims
    expect(sc).toEqual({
      ended: 5,
      run_count: 1,
      pick_count: 4,
      exclusive_count: 4,
      expired_count: 1,
      grace_ended_count: 2,
      unused_pick_count: 2,
      claimed_sec_total: 2240,
      claimed_sec_avg: 448,
      claimed_sec_p50: 100,
      claimed_sec_p95: 1200,
      claimed_sec_max: 1200,
      idle_tail_sec_total: 1810,
      pick_idle_tail_sec_avg: Math.round(1810 / 4),
      idle_tail_sec_max: 900,
      exclusive_claimed_sec_in_window: 1900,
      exclusive_idle_tail_sec_in_window: 1620,
      active_count: 1,
      active_pick_count: 1,
      active_claimed_sec_total: 300,
      active_idle_sec_total: 120,
      active_idle_sec_max: 120,
    })

    const lc = stats.by_size.large.claims
    expect(lc.ended).toBe(0)
    expect(lc.active_count).toBe(1)
    expect(lc.active_pick_count).toBe(1)
    expect(lc.active_claimed_sec_total).toBe(200)
    expect(lc.active_idle_sec_total).toBe(0)
    expect(lc.active_idle_sec_max).toBeNull()
    expect(lc.exclusive_claimed_sec_in_window).toBe(200)
    expect(lc.exclusive_idle_tail_sec_in_window).toBe(0)

    expect(stats.claims.exclusive_claimed_sec_in_window).toBe(2100)
    expect(stats.claims.exclusive_idle_tail_sec_in_window).toBe(1620)
    expect(stats.claims.active_count).toBe(2)
    expect(stats.claims.active_idle_sec_max).toBe(120)
  })
})

describe("durable wait queue", () => {
  function insert(
    db: FleetDb,
    id: string,
    overrides: Partial<Parameters<FleetDb["insertWait"]>[0]> = {},
  ) {
    return db.insertWait({
      id,
      claimKey: null,
      sessionId: "ses_a",
      size: "small",
      mode: "exclusive",
      isLong: false,
      boxKey: null,
      title: id,
      kind: null,
      requestJson: "{}",
      enqueuedAtMs: BASE,
      deadlineMs: BASE + 300_000,
      ownerBroker: "brk_1",
      blockedReason: "busy",
      ...overrides,
    })
  }

  test("wait_seq and wait_grant_seq stay monotonic across deletes and database reopen", () => {
    const dir = mkdtempSync(path.join(tmpdir(), "fleet-wait-seq-"))
    const dbPath = path.join(dir, "fleet.db")
    try {
      const db1 = FleetDb.open(dbPath)
      const w1 = insert(db1, "wait_1", { claimKey: "ck-1" })
      const w2 = insert(db1, "wait_2")
      expect([w1.seq, w2.seq]).toEqual([1, 2])
      expect(db1.deleteWait("wait_1")).toBe(true)
      expect(db1.deleteWait("wait_2")).toBe(true)
      expect(db1.recordWaitGrant("small", "ses_a", BASE)).toBe(1)
      expect(db1.recordWaitGrant("small", null, BASE + 100)).toBe(2)
      expect(db1.recordWaitGrant("large", "ses_a", BASE + 200)).toBe(3)
      db1.close()

      const db2 = FleetDb.open(dbPath)
      const w3 = insert(db2, "wait_3")
      expect(w3.seq).toBe(3)
      expect(db2.recordWaitGrant("small", "ses_b", BASE + 300)).toBe(4)
      const grants = db2.getWaitGrantMap()
      expect(grants.get("small\0ses_a")).toBe(1)
      expect(grants.get("large\0ses_a")).toBe(3)
      expect(grants.get("small\0ses_b")).toBe(4)
      expect(grants.size).toBe(3)
      db2.close()
    } finally {
      rmSync(dir, { recursive: true, force: true })
    }
  })

  test("detachBrokerWaits caps by deadline, never extends detached rows, and caps count keeping earliest seq", () => {
    const db = openDb()
    insert(db, "wait_short", { deadlineMs: BASE + 5_000 })
    insert(db, "wait_1", { deadlineMs: BASE + 300_000 })
    insert(db, "wait_2", { deadlineMs: BASE + 300_000 })
    insert(db, "wait_3", { deadlineMs: BASE + 300_000 })
    insert(db, "wait_other", { ownerBroker: "brk_2", deadlineMs: BASE + 300_000 })

    const surviving = db.detachBrokerWaits("brk_1", BASE + 1_000, 30_000, 3)
    expect(surviving.get("wait_short")).toBe(BASE + 5_000)
    expect(surviving.get("wait_1")).toBe(BASE + 31_000)
    expect(surviving.get("wait_2")).toBe(BASE + 31_000)
    // Earliest seq values are kept; wait_3 (seq 4) is evicted and omitted from surviving.
    expect(surviving.has("wait_3")).toBe(false)
    expect(db.getWait("wait_3")).toBeNull()
    // Another broker's attached ticket is untouched.
    expect(db.getWait("wait_other")?.state).toBe("attached")
    expect(db.getWait("wait_other")?.owner_broker).toBe("brk_2")
    expect(db.nextDetachedExpiryMs()).toBe(BASE + 5_000)

    // Repeated recovery/detach never extends already-detached rows, and prunes expired ones.
    const recovered = db.recoverOrphanedWaits("brk_3", BASE + 10_000, 30_000, 10)
    expect(recovered.detached).toBe(1)
    expect(recovered.pruned).toBe(1) // wait_short expired at BASE + 5_000
    expect(db.getWait("wait_short")).toBeNull()
    expect(db.getWait("wait_1")?.reconnect_until_ms).toBe(BASE + 31_000)
    expect(db.getWait("wait_other")?.reconnect_until_ms).toBe(BASE + 40_000)
  })

  test("pruneWaitGrants and pruneTelemetry bound fairness rows by age (keeping active waiters) and row cap", () => {
    const db = openDb()
    const now = BASE + WAIT_GRANT_RETENTION_MS + 60_000
    db.recordWaitGrant("small", "ses_old_idle", BASE)
    db.recordWaitGrant("small", "ses_old_waiting", BASE + 100)
    db.recordWaitGrant("small", "ses_recent", now - 1_000)
    insert(db, "wait_active", { sessionId: "ses_old_waiting", enqueuedAtMs: now - 500, deadlineMs: now + 60_000 })
    insert(db, "wait_expired", { sessionId: "ses_gone", enqueuedAtMs: BASE, deadlineMs: BASE + 1_000 })

    // pruneTelemetry keeps its existing return shape while pruning expired waits and stale grants.
    expect(db.pruneTelemetry(now)).toEqual({ rawDeleted: 0, rollupDeleted: 0, tasksDeleted: 0 })
    expect(db.getWait("wait_expired")).toBeNull()
    expect(db.getWait("wait_active")).not.toBeNull()
    expect([...db.getWaitGrantMap().keys()].sort()).toEqual(["small\0ses_old_waiting", "small\0ses_recent"])

    // Strict row cap drops the lowest grant_seq rows even when an older waiter exists.
    db.recordWaitGrant("small", "ses_new_1", now, 2)
    expect([...db.getWaitGrantMap().keys()].sort()).toEqual(["small\0ses_new_1", "small\0ses_recent"])
    expect(db.pruneWaitGrants(now, 1)).toBe(1)
    expect([...db.getWaitGrantMap().keys()]).toEqual(["small\0ses_new_1"])
  })

  test("deleteWaitIfOwned respects broker ownership and optional detached deletion", () => {
    const db = openDb()
    insert(db, "wait_1", { ownerBroker: "brk_1" })
    expect(db.deleteWaitIfOwned("wait_1", "brk_2", true)).toBe(false)
    db.detachBrokerWaits("brk_1", BASE, 30_000)
    expect(db.deleteWaitIfOwned("wait_1", "brk_1", false)).toBe(false)
    expect(db.deleteWaitIfOwned("wait_1", "brk_1", true)).toBe(true)
    expect(db.getWait("wait_1")).toBeNull()
  })
})


test("snapshots read each history tail once and change counts skip telemetry", () => {
  const db = openDb()
  const box = db.registerBox({ key: "worker", name: "worker", transport: "ssh" })
  for (let i = 0; i < 300; i++) db.insertLoadSample(sample(box.id, BASE + i))
  db.claimTask({ boxId: box.id, title: "active" })
  const meta = { serverHostname: "host", polling: false, lastPollAtMs: null, nowMs: BASE + 300 }
  const { snapshot, candidates } = db.snapshotWithCandidates({ ...meta, historyLimit: 2 })
  expect(snapshot.boxes[0]!.history.map((s) => s.at_ms)).toEqual([BASE + 298, BASE + 299])
  expect(candidates[0]!.latest).toBe(snapshot.boxes[0]!.latest)
  expect(db.getSnapshot({ ...meta, historyLimit: 0 }).boxes[0]!.latest?.at_ms).toBe(BASE + 299)
  const unexpected = (): never => { throw new Error("unexpected history read") }
  db.getHistory = unexpected
  db.getLatestSample = unexpected
  expect(db.changeCounts()).toEqual({ boxes: 1, active_tasks: 1 })
})