import { describe, expect, test } from "bun:test"
import {
  compareSortKeys,
  countFreeWorkersBySize,
  describeLargeNeed,
  formatBoxHardware,
  isMasterBox,
  pinnedUnsatisfiableReason,
  rankBoxes,
  scoreRepoOnBox,
} from "./rank.ts"
import { classifyBoxSize, resolveRequestSize } from "./types.ts"
import type {
  BoxCandidate,
  BoxRow,
  CheckoutRow,
  LoadSample,
  PickRequest,
  RepoRequirement,
  TaskMode,
  TaskRepoRow,
  TaskRow,
} from "./types.ts"

const GIB = 1024 * 1024 * 1024
const NOW = 1_700_000_000_000

function box(over: Partial<BoxRow> = {}): BoxRow {
  return {
    id: 2,
    key: "w1",
    name: "worker 1",
    is_master: 0,
    machine_uid: null,
    transport: "ssh",
    address: "w1",
    role: "worker",
    state: "active",
    os: "linux",
    arch: "x64",
    cores: 16,
    ram_bytes: 64 * GIB,
    disk_bytes: 500 * GIB,
    max_slots: null,
    load_ceiling: null,
    tags: [],
    scan_roots: [],
    boot_id: null,
    home_dir: null,
    worker_version: "1.0.0",
    connection_type: null,
    connection_path: null,
    connection_rtt_ms: null,
    last_seen_ms: NOW - 5_000,
    last_repo_scan_ms: NOW - 30_000,
    last_error: null,
    notes: null,
    gc_enabled: null,
    needs_clean: 0,
    dirty_reason: null,
    created_at_ms: NOW - 1_000_000,
    updated_at_ms: NOW - 1_000_000,
    ...over,
  }
}

function sample(over: Partial<LoadSample> = {}): LoadSample {
  return {
    box_id: 2,
    at_ms: NOW - 5_000,
    load1: 0,
    load5: 0,
    load15: 0,
    cpu_pct: 5,
    mem_used: 10 * GIB,
    mem_avail: 54 * GIB,
    mem_total: 64 * GIB,
    pressure: "normal",
    psi_some: 0,
    psi_full: 0,
    disk_free: 400 * GIB,
    disk_total: 500 * GIB,
    ext_claims: 0,
    ...over,
  }
}

function checkout(over: Partial<CheckoutRow> = {}): CheckoutRow {
  return {
    box_id: 2,
    path: "/w/a",
    common_git_dir: "/w/.git",
    repo_slug: "acme/alpha",
    remote_url: null,
    branch: "main",
    head_sha: "aaaa1111ffff0000",
    dirty: 0,
    dirty_count: 0,
    is_worktree: 0,
    owner_session: null,
    checked_at_ms: NOW - 30_000,
    ...over,
  }
}

function task(over: Partial<TaskRow> = {}): TaskRow {
  return {
    id: "t1",
    claim_key: null,
    box_id: 2,
    box_key: "w1",
    title: "task",
    kind: null,
    owner_session: null,
    owner_agent: null,
    shell_id: null,
    mode: "exclusive",
    est_ram_bytes: 0,
    est_cores: 1,
    status: "running",
    fence: 1,
    created_at_ms: NOW - 300_000,
    heartbeat_at_ms: NOW - 1_000,
    lease_expires_at_ms: NOW + 600_000,
    grace_sec: 900,
    has_run_shell: 0,
    last_exit_code: null,
    ended_at_ms: null,
    error: null,
    last_output_size: 0,
    last_progress_at_ms: NOW,
    hung_since_ms: null,
    hung_reason: null,
    repos: [],
    ...over,
  }
}

function lock(
  path: string,
  over: Partial<TaskRepoRow> = {},
): TaskRepoRow {
  return {
    task_id: "t1",
    repo_slug: "acme/alpha",
    checkout_path: path,
    target_commit: null,
    target_branch: null,
    mode: "exclusive",
    active_lock: 1,
    ...over,
  }
}

function cand(
  b: BoxRow,
  latest: LoadSample | null,
  checkouts: readonly CheckoutRow[] = [],
  activeTasks: readonly TaskRow[] = [],
): BoxCandidate {
  return { box: b, latest, checkouts, activeTasks }
}

const reqs: readonly RepoRequirement[] = [
  { repo: "acme/alpha", commit: "aaaa1111", branch: "main" },
  { repo: "acme/beta", commit: "bbbb2222", branch: "release/v1" },
]

const alphaExact = checkout({ repo_slug: "acme/alpha", path: "/w/a", head_sha: "aaaa1111ffff0000", branch: "main" })
const betaExact = checkout({ repo_slug: "acme/beta", path: "/w/b", head_sha: "bbbb2222aaaa0000", branch: "release/v1" })
const betaBranch = checkout({ repo_slug: "acme/beta", path: "/w/b", head_sha: "cccc3333dddd0000", branch: "release/v1" })
const betaWarm = checkout({ repo_slug: "acme/beta", path: "/w/b", head_sha: "dddd4444eeee0000", branch: "feature/x" })
const alphaBranch = checkout({ repo_slug: "acme/alpha", path: "/w/a", head_sha: "eeee5555ffff0000", branch: "main" })
const alphaWarm = checkout({ repo_slug: "acme/alpha", path: "/w/a", head_sha: "ffff6666aaaa0000", branch: "feature/y" })

function simpleBox(id: number, key: string, over: Partial<BoxRow> = {}): BoxCandidate {
  return cand(box({ id, key, name: key, ...over }), sample({ box_id: id }))
}

function keys(result: ReturnType<typeof rankBoxes>): string[] {
  return result.ranked.map((r) => r.box_key)
}

describe("isMasterBox", () => {
  test("detects every master spelling", () => {
    expect(isMasterBox(box({ is_master: 1, transport: "ssh", role: "worker", key: "w1" }))).toBe(true)
    expect(isMasterBox(box({ is_master: 0, transport: "local", role: "worker", key: "w1" }))).toBe(true)
    expect(isMasterBox(box({ is_master: 0, transport: "ssh", role: "master", key: "w1" }))).toBe(true)
    expect(isMasterBox(box({ is_master: 0, transport: "ssh", role: "worker", key: "local" }))).toBe(true)
    expect(isMasterBox(box())).toBe(false)
  })
})

describe("step 0: master exclusion", () => {
  test("an idle, fully-matching master is never ranked", () => {
    const master = cand(
      box({ id: 1, key: "local", name: "local", is_master: 1, transport: "local", role: "master" }),
      sample({ box_id: 1 }),
      [alphaExact, betaExact],
    )
    const worker = simpleBox(2, "w1")

    const open = rankBoxes([master, worker], { repos: reqs, now_ms: NOW })
    expect(open.ranked.map((r) => r.box_key)).toEqual(["w1"])
    expect(open.excluded).toContainEqual({ box_key: "local", reason: "master box is never selectable" })

    // Even an explicit pin cannot resurrect the master.
    const pinned = rankBoxes([master, worker], { repos: reqs, box: "local", now_ms: NOW })
    expect(pinned.ranked).toHaveLength(0)
    expect(pinned.excluded).toContainEqual({ box_key: "local", reason: "master box is never selectable" })
  })
})

describe("worked example 1: coverage ladder (2-repo chain)", () => {
  test("ranks 2/2 exact > 1/2 branch > 1/2 warm > 1/2 zero > 2/2 branch > 2/2 warm > 1/2 warm > 0/2", () => {
    const fleet = [
      // Ids descend in expected order, so box.id alone cannot produce this ranking.
      cand(box({ id: 17, key: "a", name: "a" }), sample({ box_id: 17 }), [alphaExact, betaExact]),
      cand(box({ id: 16, key: "b", name: "b" }), sample({ box_id: 16 }), [alphaExact, betaBranch]),
      cand(box({ id: 15, key: "c", name: "c" }), sample({ box_id: 15 }), [alphaExact, betaWarm]),
      cand(box({ id: 14, key: "d", name: "d" }), sample({ box_id: 14 }), [alphaExact]),
      cand(box({ id: 13, key: "e", name: "e" }), sample({ box_id: 13 }), [alphaBranch, betaBranch]),
      cand(box({ id: 12, key: "f", name: "f" }), sample({ box_id: 12 }), [alphaWarm, betaWarm]),
      cand(box({ id: 11, key: "g", name: "g" }), sample({ box_id: 11 }), [alphaWarm]),
      cand(box({ id: 10, key: "h", name: "h" }), sample({ box_id: 10 }), []),
    ]

    const result = rankBoxes(fleet, { repos: reqs, now_ms: NOW })
    expect(keys(result)).toEqual(["a", "b", "c", "d", "e", "f", "g", "h"])
    expect(result.ranked.map((r) => [...r.coverage])).toEqual([
      [2, 2, 2, 2],
      [1, 1, 2, 2],
      [1, 1, 1, 2],
      [1, 1, 1, 1],
      [0, 0, 2, 2],
      [0, 0, 0, 2],
      [0, 0, 0, 1],
      [0, 0, 0, 0],
    ])
    // Every one of these is idle, so all are admissible and differ only on coverage.
    expect(result.ranked.every((r) => r.admissible)).toBe(true)
  })
})

describe("worked example 2: an idle box missing one repo beats a busy box with 2/2", () => {
  test("admissibility outranks coverage", () => {
    const idle = cand(
      box({ id: 21, key: "idle", name: "idle", max_slots: 2 }),
      sample({ box_id: 21, load1: 0.4 }),
      [alphaExact],
    )
    // Two external claims fill both slots, so the box is full without holding a
    // task of our own (which would now hard-exclude it from an exclusive pick).
    const busy = cand(
      box({ id: 20, key: "busy", name: "busy", max_slots: 2 }),
      sample({ box_id: 20, load1: 0.4, ext_claims: 2 }),
      [alphaExact, betaExact],
    )

    const result = rankBoxes([busy, idle], { repos: reqs, now_ms: NOW })
    expect(result.ranked.map((r) => r.box_key)).toEqual(["idle", "busy"])
    expect(result.ranked[0].admissible).toBe(true)
    expect(result.ranked[1].admissible).toBe(false)
    expect(result.ranked[1].coverage).toEqual([2, 2, 2, 2])
  })
})

describe("worked example 3: a locked checkout degrades 4 -> 1", () => {
  test("score detail: unlocked 4 > conflicted 1 > missing 0", () => {
    const lockTask = task({ id: "lock", mode: "exclusive", repos: [lock("/w/a", { mode: "exclusive" })] })
    const req = reqs[0]

    const unlocked = scoreRepoOnBox(req, "exclusive", undefined, [alphaExact], [])
    const conflicted = scoreRepoOnBox(req, "exclusive", undefined, [alphaExact], [lockTask])
    const missing = scoreRepoOnBox(req, "exclusive", undefined, [], [lockTask])

    expect(unlocked.score).toBe(4)
    expect(unlocked.tier).toBe("exact_clean")
    expect(conflicted.score).toBe(1)
    expect(conflicted.tier).toBe("warm_or_conflicted")
    expect(conflicted.conflicted).toBe(true)
    expect(conflicted.needs_worktree).toBe(true)
    expect(missing.score).toBe(0)
    expect(missing.tier).toBe("missing")
  })

  test("rank: conflicted still beats missing, loses to unlocked", () => {
    // Equal task counts on purpose: tier 2 (active exclusive tasks) comes before
    // coverage, so the comparison isolates the repo affinity difference. The tasks
    // are readonly only so their boxes stay eligible for an exclusive pick; the
    // checkout locks they take are still exclusive and block /w/a.
    const unlocked = cand(box({ id: 32, key: "unlocked", name: "unlocked" }), sample({ box_id: 32 }), [alphaExact])
    const conflicted = cand(
      box({ id: 31, key: "conflicted", name: "conflicted" }),
      sample({ box_id: 31 }),
      [alphaExact],
      [task({ id: "lock", box_id: 31, box_key: "conflicted", mode: "readonly", repos: [lock("/w/a")] })],
    )
    const missing = cand(
      box({ id: 30, key: "missing", name: "missing" }),
      sample({ box_id: 30 }),
      [],
      [
        task({
          id: "other",
          box_id: 30,
          box_key: "missing",
          mode: "readonly",
          repos: [lock("/w/other", { repo_slug: "acme/omega" })],
        }),
      ],
    )

    const result = rankBoxes([missing, conflicted, unlocked], { repos: [reqs[0]], now_ms: NOW })
    expect(keys(result)).toEqual(["unlocked", "conflicted", "missing"])
    expect(result.ranked[1].repo_matches[0].score).toBe(1)
    expect(result.ranked[2].repo_matches[0].score).toBe(0)
  })

  test("a foreign dirty checkout blocks an exclusive task, the caller's own does not", () => {
    const foreign = checkout({ ...alphaExact, dirty: 1, owner_session: "someone-else" })
    const req = reqs[0]
    expect(scoreRepoOnBox(req, "exclusive", "me", [foreign], []).score).toBe(1)
    expect(scoreRepoOnBox(req, "exclusive", "someone-else", [foreign], []).score).toBe(3)
    // Readonly work never clobbers, so a dirty checkout is still usable.
    expect(scoreRepoOnBox(req, "readonly", "me", [foreign], []).score).toBe(3)
  })
})

describe("per-repo lock mode", () => {
  test("a readonly repo lock on an exclusive task does not block a readonly reader at the same commit", () => {
    const req = reqs[0] // acme/alpha @ aaaa1111 (branch main)

    // The task as a whole is exclusive, but its hold on acme/alpha is readonly.
    const readonlyHold = (mode: TaskMode) =>
      task({
        id: "hold-" + mode,
        mode: "exclusive",
        repos: [
          lock("/w/a", {
            task_id: "hold-" + mode,
            repo_slug: "acme/alpha",
            target_commit: "aaaa1111ffff0000",
            target_branch: "main",
            mode,
          }),
        ],
      })

    const shared = scoreRepoOnBox(req, "readonly", undefined, [alphaExact], [readonlyHold("readonly")])
    expect(shared.conflicted).toBe(false)
    expect(shared.score).toBe(4)
    expect(shared.tier).toBe("exact_clean")

    // The same hold taken exclusively does block it, degrading 4 -> 1.
    const blocked = scoreRepoOnBox(req, "readonly", undefined, [alphaExact], [readonlyHold("exclusive")])
    expect(blocked.conflicted).toBe(true)
    expect(blocked.score).toBe(1)
    expect(blocked.tier).toBe("warm_or_conflicted")
  })

  test("rank: a readonly-held checkout keeps its exact affinity for a readonly request", () => {
    const holder = (mode: TaskMode, boxId: number, key: string) =>
      cand(
        box({ id: boxId, key, name: key }),
        sample({ box_id: boxId }),
        [alphaExact],
        [
          task({
            id: "hold-" + mode,
            box_id: boxId,
            box_key: key,
            mode: "exclusive",
            repos: [
              lock("/w/a", { task_id: "hold-" + mode, mode, target_commit: "aaaa1111ffff0000", target_branch: "main" }),
            ],
          }),
        ],
      )

    const result = rankBoxes([holder("exclusive", 34, "blocked"), holder("readonly", 33, "shared")], {
      repos: [reqs[0]],
      mode: "readonly",
      now_ms: NOW,
    })
    expect(result.ranked.map((r) => r.box_key)).toEqual(["shared", "blocked"])
    expect(result.ranked[0].repo_matches[0].score).toBe(4)
    expect(result.ranked[1].repo_matches[0].score).toBe(1)
  })
})

describe("worked example 4: all workers busy", () => {
  const master = () =>
    cand(
      box({ id: 40, key: "local", name: "local", is_master: 1, transport: "local", role: "master" }),
      sample({ box_id: 40 }),
      [alphaExact, betaExact],
    )
  const busyWorker = (id: number, key: string, load1: number) =>
    cand(
      box({ id, key, name: key, cores: 8, max_slots: 1 }),
      sample({ box_id: id, load1 }),
      [],
      [
        task({
          id: "busy-" + key,
          box_id: id,
          box_key: key,
          mode: "exclusive",
          est_cores: 0.5,
          created_at_ms: NOW - 300_000,
        }),
      ],
    )
  const fleet = () => [master(), busyWorker(41, "w1", 3), busyWorker(42, "w2", 1), busyWorker(43, "w3", 2)]

  test("an exclusive pick waits rather than stacking a second exclusive task, never the master", () => {
    const result = rankBoxes(fleet(), { repos: reqs, now_ms: NOW })

    // Every worker already holds an exclusive task, so none is eligible. The
    // caller is told to wait; it must not pile onto a box or fall back to master.
    expect(result.ranked).toHaveLength(0)
    for (const key of ["w1", "w2", "w3"]) {
      expect(result.excluded).toContainEqual({ box_key: key, reason: "box already has an active exclusive task" })
    }
    expect(result.excluded).toContainEqual({ box_key: "local", reason: "master box is never selectable" })
    expect(result.ranked.some((r) => r.box_id === 40)).toBe(false)
  })

  test("a readonly pick still ranks every busy worker, least loaded first", () => {
    const result = rankBoxes(fleet(), { repos: reqs, mode: "readonly", now_ms: NOW })

    expect(result.ranked.map((r) => r.box_key)).toEqual(["w2", "w3", "w1"])
    expect(result.ranked.every((r) => r.active_excl_tasks === 1)).toBe(true)
    expect(result.ranked.some((r) => r.box_id === 40)).toBe(false)
  })
})

describe("admission gates", () => {
  test("15 GiB box: the 15% reserve rejects an estimate that would cross it", () => {
    const small = () =>
      cand(
        box({ id: 50, key: "small", name: "small", cores: 8, ram_bytes: 15 * GIB }),
        sample({ box_id: 50, mem_total: 15 * GIB, mem_used: 12 * GIB, mem_avail: 3 * GIB, load1: 0 }),
      )

    const big = rankBoxes([small()], { repos: [], est_ram_mb: 1200, now_ms: NOW }).ranked[0]
    expect(big.admissible).toBe(false)
    expect(big.admission_reasons.some((r) => r.startsWith("RAM"))).toBe(true)

    const fits = rankBoxes([small()], { repos: [], est_ram_mb: 400, now_ms: NOW }).ranked[0]
    expect(fits.admissible).toBe(true)
  })

  test("elevated PSI or memory pressure blocks admission", () => {
    const withSample = (overrides: Partial<LoadSample>) =>
      cand(
        box({ id: 51, key: "p", name: "p", cores: 8, ram_bytes: 32 * GIB }),
        sample({ box_id: 51, mem_total: 32 * GIB, mem_avail: 24 * GIB, ...overrides }),
      )

    expect(rankBoxes([withSample({ psi_some: 12 })], { repos: [], now_ms: NOW }).ranked[0].admissible).toBe(false)
    expect(rankBoxes([withSample({ psi_full: 2 })], { repos: [], now_ms: NOW }).ranked[0].admissible).toBe(false)
    expect(rankBoxes([withSample({ psi_full: 1.9 })], { repos: [], now_ms: NOW }).ranked[0].admissible).toBe(true)
    expect(rankBoxes([withSample({ pressure: "warning" })], { repos: [], now_ms: NOW }).ranked[0].admissible).toBe(false)
    expect(rankBoxes([withSample({ pressure: "critical" })], { repos: [], now_ms: NOW }).ranked[0].admissible).toBe(false)
  })
})

describe("static capabilities", () => {
  test("os/arch synonyms normalize (macos == darwin, aarch64 == arm64)", () => {
    const mac = cand(
      box({ id: 60, key: "mac", name: "mac", os: "darwin", arch: "arm64" }),
      sample({ box_id: 60 }),
    )
    const linux = cand(
      box({ id: 61, key: "linux", name: "linux", os: "linux", arch: "x86_64" }),
      sample({ box_id: 61 }),
    )

    const macResult = rankBoxes([mac, linux], { os: "macos", arch: "aarch64", now_ms: NOW })
    expect(macResult.ranked.map((r) => r.box_key)).toEqual(["mac"])
    expect(macResult.excluded).toContainEqual({
      box_key: "linux",
      reason: "os mismatch (needs macos)",
    })

    // Case-insensitive in both directions.
    const caseResult = rankBoxes([linux], { os: "LINUX", arch: "X86_64", now_ms: NOW })
    expect(caseResult.ranked.map((r) => r.box_key)).toEqual(["linux"])
  })

  test("tags and paired transport are hard filters", () => {
    const tagged = cand(
      box({ id: 62, key: "tagged", name: "tagged", transport: "paired", tags: ["GPU", "fast-disk"] }),
      sample({ box_id: 62 }),
    )
    const ok = rankBoxes([tagged], { tags: ["gpu"], need_paired: true, now_ms: NOW })
    expect(ok.ranked).toHaveLength(1)

    const noTag = rankBoxes([tagged], { tags: ["gpu", "arm"], now_ms: NOW })
    expect(noTag.ranked).toHaveLength(0)
    expect(noTag.excluded[0].reason).toBe("missing tags: arm")

    const sshBox = cand(box({ id: 63, key: "sshbox", name: "sshbox", transport: "ssh" }), sample({ box_id: 63 }))
    const sshResult = rankBoxes([sshBox], { need_paired: true, now_ms: NOW })
    expect(sshResult.excluded[0].reason).toBe("paired transport required")
  })
})


describe("step 0: selection filters", () => {
  test("a pin restricts the fleet to that worker", () => {
    const w1 = simpleBox(70, "w1")
    const w2 = simpleBox(71, "w2")
    const result = rankBoxes([w1, w2], { box: "w2", now_ms: NOW })
    expect(result.ranked.map((r) => r.box_key)).toEqual(["w2"])
    expect(result.excluded).toContainEqual({ box_key: "w1", reason: "not pinned box" })
  })

  test("monitor boxes are only usable when pinned for readonly work", () => {
    const monitor = (id: number) =>
      cand(box({ id, key: "mon", name: "mon", role: "monitor" }), sample({ box_id: id }))

    expect(rankBoxes([monitor(72)], { now_ms: NOW }).excluded[0].reason).toBe("box is monitor-only")
    expect(rankBoxes([monitor(72)], { box: "mon", now_ms: NOW }).excluded[0].reason).toBe("box is monitor-only")
    expect(rankBoxes([monitor(72)], { box: "mon", mode: "exclusive", now_ms: NOW }).ranked).toHaveLength(0)
    const readonly = rankBoxes([monitor(72)], { box: "mon", mode: "readonly", now_ms: NOW })
    expect(readonly.ranked.map((r) => r.box_key)).toEqual(["mon"])
  })

  test("non-active and stale boxes are excluded", () => {
    expect(rankBoxes([simpleBox(73, "drain", { state: "draining" })], { now_ms: NOW }).excluded[0].reason).toBe(
      "box is draining",
    )

    const stale = cand(box({ id: 74, key: "stale", name: "stale", last_seen_ms: NOW - 60_000 }), sample({ box_id: 74 }))
    expect(rankBoxes([stale], { now_ms: NOW }).excluded[0].reason).toBe("telemetry stale or missing")

    const probed = cand(box({ id: 75, key: "noprobe", name: "noprobe" }), null)
    expect(rankBoxes([probed], { now_ms: NOW }).excluded[0].reason).toBe("telemetry stale or missing")

    const neverSeen = cand(box({ id: 76, key: "never", name: "never", last_seen_ms: null }), sample({ box_id: 76 }))
    expect(rankBoxes([neverSeen], { now_ms: NOW }).excluded[0].reason).toBe("telemetry stale or missing")
  })

  test("a box needing cleanup is excluded from both exclusive and readonly picks", () => {
    const dirty = simpleBox(77, "dirty", { needs_clean: 1, dirty_reason: "expired lease pids 12, 34" })
    for (const mode of ["exclusive", "readonly"] as const) {
      const result = rankBoxes([dirty], { mode, now_ms: NOW })
      expect(result.ranked).toHaveLength(0)
      expect(result.excluded).toContainEqual({
        box_key: "dirty",
        reason: "box needs cleanup (expired lease pids 12, 34)",
      })
    }
  })

  test("a box needing cleanup without a reason still names the state", () => {
    const result = rankBoxes([simpleBox(78, "dirty2", { needs_clean: 1 })], { now_ms: NOW })
    expect(result.ranked).toHaveLength(0)
    expect(result.excluded).toContainEqual({ box_key: "dirty2", reason: "box needs cleanup" })
  })
})

describe("compareSortKeys", () => {
  test("compares left to right and treats NaN as Infinity", () => {
    const base = [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1] as const
    const later = [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2] as const
    expect(compareSortKeys(base, later)).toBe(-1)
    expect(compareSortKeys(later, base)).toBe(1)
    expect(compareSortKeys(base, base)).toBe(0)
    const nanKey = [NaN, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1] as const
    const infKey = [Infinity, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1] as const
    expect(compareSortKeys(nanKey, infKey)).toBe(0)
    expect(compareSortKeys(infKey, later)).toBe(1)
  })
})

/* ------------------------------------------------------------------ */
/* Randomised property test: 200 seeded fleets.                        */
/* ------------------------------------------------------------------ */

function mulberry32(seed: number): () => number {
  let a = seed >>> 0
  return () => {
    a = (a + 0x6d2b79f5) >>> 0
    let t = a
    t = Math.imul(t ^ (t >>> 15), t | 1)
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61)
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296
  }
}

const rand = mulberry32(0x5eed_1234)
const ri = (n: number): number => Math.floor(rand() * n)
function pick<T>(items: readonly T[]): T {
  return items[ri(items.length)]
}
function hex8(): string {
  let s = ""
  for (let i = 0; i < 8; i++) s += "0123456789abcdef"[ri(16)]
  return s
}

function indexOfKey(result: ReturnType<typeof rankBoxes>, key: string): number {
  return result.ranked.findIndex((r) => r.box_key === key)
}

describe("randomised fleets (200 trials)", () => {
  test("master excluded, total order, exact and partial coverage always win", () => {
    const repoPool = ["acme/alpha", "acme/beta", "acme/gamma", "acme/delta"] as const

    for (let trial = 0; trial < 200; trial++) {
      const repoCount = 1 + ri(4)
      const chosen = new Set<string>()
      while (chosen.size < repoCount) chosen.add(pick(repoPool))
      const requirements: RepoRequirement[] = [...chosen].map((repo, i) => ({
        repo,
        commit: hex8(),
        branch: i % 2 === 0 ? "main" : undefined,
      }))
      const taskMode = pick(["exclusive", "readonly"] as const)

      // Master: idle and perfectly matched, so it would win every tier if selectable.
      const masterCheckouts = requirements.map((req) =>
        checkout({
          box_id: 1,
          path: "/local/" + req.repo,
          repo_slug: req.repo,
          head_sha: req.commit! + "1234abcd",
          branch: req.branch ?? "main",
        }),
      )
      const master = cand(
        box({
          id: 1,
          key: "local",
          name: "local",
          is_master: 1,
          transport: "local",
          role: "master",
          os: "darwin",
          arch: "arm64",
        }),
        sample({ box_id: 1, load1: 0, mem_avail: 60 * GIB }),
        masterCheckouts,
      )

      const workers: BoxCandidate[] = []
      const workerCount = 1 + ri(10)
      for (let i = 0; i < workerCount; i++) {
        const id = 2 + i
        const key = "w" + id
        const cores = pick([4, 8, 16, 32] as const)
        const ram = cores * 2 * GIB
        const fresh = i === 0 ? true : ri(5) !== 0
        const lastSeen = fresh ? NOW - ri(10_000) : NOW - 60_000 - ri(120_000)

        const checkouts: CheckoutRow[] = []
        for (const req of requirements) {
          const count = ri(3)
          for (let k = 0; k < count; k++) {
            const atTarget = ri(2) === 0
            checkouts.push(
              checkout({
                box_id: id,
                path: "/w" + id + "/" + k + "/" + req.repo,
                common_git_dir: "/w" + id + "/.git",
                repo_slug: req.repo,
                head_sha: atTarget ? req.commit! + "abcdef01" : hex8() + hex8(),
                branch: atTarget ? (req.branch ?? "main") : pick(["main", "dev", "feature/x"]),
                dirty: ri(4) === 0 ? 1 : 0,
                owner_session: pick(["s1", null]),
              }),
            )
          }
        }

        const tasks: TaskRow[] = []
        const taskCount = ri(4)
        for (let k = 0; k < taskCount; k++) {
          const mode = pick(["exclusive", "readonly"] as const)
          const lockedCheckout = checkouts.length > 0 && ri(2) === 0 ? pick(checkouts) : null
          const taskId = "t" + trial + "-" + id + "-" + k
          tasks.push(
            task({
              id: taskId,
              box_id: id,
              box_key: key,
              mode,
              est_cores: 0.25 + rand() * 2,
              est_ram_bytes: rand() * 4 * GIB,
              created_at_ms: NOW - ri(300_000),
              repos: lockedCheckout
                ? [
                    lock(lockedCheckout.path, {
                      task_id: taskId,
                      repo_slug: lockedCheckout.repo_slug,
                      mode,
                      active_lock: 1,
                    }),
                  ]
                : [],
            }),
          )
        }

        const latest = fresh
          ? sample({
              box_id: id,
              load1: rand() * cores * 1.6,
              cpu_pct: rand() * 100,
              mem_total: ram,
              mem_used: ram * (0.2 + rand() * 0.6),
              mem_avail: ram * (0.05 + rand() * 0.6),
              pressure: pick(["normal", "normal", "normal", "warning"] as const),
              psi_some: pick([null, 0, 3, 8, 12, 20] as const),
              psi_full: pick([null, 0, 1, 2, 4] as const),
              disk_free: GIB * (2 + rand() * 480),
              disk_total: 500 * GIB,
              ext_claims: ri(3),
            })
          : null

        workers.push(
          cand(
            box({
              id,
              key,
              name: key,
              cores,
              ram_bytes: ram,
              transport: pick(["ssh", "paired"] as const),
              last_seen_ms: lastSeen,
            }),
            latest,
            checkouts,
            tasks,
          ),
        )
      }

      const request: PickRequest = {
        repos: requirements,
        mode: taskMode,
        est_ram_mb: ri(2000),
        est_cores: 0.25 + ri(4) * 0.5,
        now_ms: NOW,
      }
      const result = rankBoxes([master, ...workers], request)

      // (a) the master never appears in ranked
      expect(result.ranked.some((r) => r.box_id === 1 || r.box_key === "local")).toBe(false)
      expect(result.excluded).toContainEqual({ box_key: "local", reason: "master box is never selectable" })

      // (b) strict total order
      for (let i = 0; i + 1 < result.ranked.length; i++) {
        expect(compareSortKeys(result.ranked[i].sort_key, result.ranked[i + 1].sort_key)).toBeLessThan(0)
      }

      // (b2) an exclusive pick never returns a box already holding an exclusive
      // task: no two exclusive tasks may ever share a box.
      if (taskMode === "exclusive") {
        for (const r of result.ranked) {
          const source = workers.find((w) => w.box.key === r.box_key)!
          expect(source.activeTasks.some((t) => t.mode === "exclusive")).toBe(false)
        }
      }

      // (c) adding an exact repo match to an otherwise identical clone strictly improves rank
      const reqA: RepoRequirement = { repo: "acme/prop", commit: "abcdef12", branch: "main" }
      const reqB: RepoRequirement = { repo: "acme/prop2", commit: "12345678", branch: "main" }
      const cloneSample = (id: number) => sample({ box_id: id, load1: 1, mem_avail: 40 * GIB, mem_total: 64 * GIB })
      const cloneCheckout = (boxId: number) =>
        checkout({
          box_id: boxId,
          path: "/p/" + boxId,
          repo_slug: "acme/prop",
          head_sha: "abcdef12ffff0000",
          branch: "main",
          dirty: 0,
        })

      const exact = cand(box({ id: 901, key: "p-exact", name: "p-exact" }), cloneSample(901), [cloneCheckout(901)])
      const empty = cand(box({ id: 900, key: "p-empty", name: "p-empty" }), cloneSample(900), [])
      const pair = rankBoxes([empty, exact], { repos: [reqA], now_ms: NOW })
      expect(indexOfKey(pair, "p-exact")).toBeLessThan(indexOfKey(pair, "p-empty"))

      // (d) partial coverage 1/2 strictly beats 0/2 on identical boxes
      const partial = cand(
        box({ id: 903, key: "p-partial", name: "p-partial" }),
        cloneSample(903),
        [cloneCheckout(903)],
      )
      const none = cand(box({ id: 902, key: "p-none", name: "p-none" }), cloneSample(902), [])
      const coveragePair = rankBoxes([none, partial], { repos: [reqA, reqB], now_ms: NOW })
      expect(coveragePair.ranked.find((r) => r.box_key === "p-partial")!.coverage).toEqual([1, 1, 1, 1])
      expect(coveragePair.ranked.find((r) => r.box_key === "p-none")!.coverage).toEqual([0, 0, 0, 0])
      expect(indexOfKey(coveragePair, "p-partial")).toBeLessThan(indexOfKey(coveragePair, "p-none"))
    }
  })

  test("full-box est_cores admits idle workers with sub-0.5 background load jitter", () => {
    const idleZero = cand(box({ id: 1, key: "w0", cores: 4 }), sample({ box_id: 1, load1: 0.0 }))
    const idleJitter = cand(box({ id: 2, key: "w1", cores: 4 }), sample({ box_id: 2, load1: 0.07 }))
    const idleEdge = cand(box({ id: 3, key: "w2", cores: 4 }), sample({ box_id: 3, load1: 0.49 }))
    const busyOneCore = cand(box({ id: 4, key: "w3", cores: 4 }), sample({ box_id: 4, load1: 0.6 }))
    const saturated = cand(box({ id: 5, key: "w4", cores: 4 }), sample({ box_id: 5, load1: 4.0 }))

    const res = rankBoxes([saturated, busyOneCore, idleEdge, idleJitter, idleZero], {
      est_cores: 4,
      now_ms: NOW,
    })
    const byKey = Object.fromEntries(res.ranked.map((r) => [r.box_key, r]))
    expect(byKey.w0.admissible).toBe(true)
    expect(byKey.w1.admissible).toBe(true)
    expect(byKey.w2.admissible).toBe(true)
    expect(byKey.w3.admissible).toBe(false)
    expect(byKey.w4.admissible).toBe(false)
    // Exact unrounded load still orders admissible workers.
    expect(res.ranked.slice(0, 3).map((r) => r.box_key)).toEqual(["w0", "w1", "w2"])

    // A job larger than the box ceiling stays inadmissible even at 0.0 load
    // (3 cores on a 2-core box stays a small request: est_cores 5 would instead
    // make it a large request and exclude the small box outright).
    const twoCore = cand(box({ id: 1, key: "w0", cores: 2 }), sample({ box_id: 1, load1: 0.0 }))
    const tooBig = rankBoxes([twoCore], { est_cores: 3, now_ms: NOW })
    expect(tooBig.ranked[0].admissible).toBe(false)

    // est_cores 5 is a large request, so a 4-core box is out of its class.
    const largeOnSmall = rankBoxes([idleZero], { est_cores: 5, now_ms: NOW })
    expect(largeOnSmall.ranked).toHaveLength(0)
    expect(largeOnSmall.excluded).toContainEqual({
      box_key: "w0",
      reason: "box is small (request requires large)",
    })
  })
})

/* ------------------------------------------------------------------ */
/* Reserved capacity for long work.                                    */
/* ------------------------------------------------------------------ */

describe("reserved capacity", () => {
  test("long work cannot take the last free worker", () => {
    const only = simpleBox(80, "only")
    const longRequests: PickRequest[] = [
      { kind: "hunt" },
      { kind: "  BENCHMARK " },
      { est_duration_min: 30 },
      { long: true },
      { long: true, kind: "test" },
    ]
    for (const request of longRequests) {
      const result = rankBoxes([only], { ...request, reserved_free_boxes: 1, now_ms: NOW })
      expect(result.ranked).toHaveLength(0)
      expect(result.excluded).toContainEqual({
        box_key: "only",
        reason: "reserved for short work (1 free large <= 1 reserved)",
      })
    }

    // A pin does not bypass the reserve: long work still cannot take it.
    const pinned = rankBoxes([only], { box: "only", kind: "hunt", reserved_free_boxes: 1, now_ms: NOW })
    expect(pinned.ranked).toHaveLength(0)
    expect(pinned.excluded).toContainEqual({
      box_key: "only",
      reason: "reserved for short work (1 free large <= 1 reserved)",
    })
  })

  test("long work is allowed when there is surplus free capacity", () => {
    const fleet = [simpleBox(81, "w1"), simpleBox(82, "w2")]
    const result = rankBoxes(fleet, { kind: "hunt", reserved_free_boxes: 1, now_ms: NOW })
    expect(result.ranked.map((r) => r.box_key)).toEqual(["w1", "w2"])
    expect(result.excluded).toHaveLength(0)

    // With an explicit reserve of 0 the ranker behaves as before.
    const open = rankBoxes([simpleBox(83, "solo")], { kind: "hunt", now_ms: NOW })
    expect(open.ranked.map((r) => r.box_key)).toEqual(["solo"])
  })

  test("short work always takes the last free box", () => {
    const only = simpleBox(84, "only")
    const shortRequests: PickRequest[] = [
      { kind: "test" },
      { kind: "verify" },
      {},
      { kind: "hunt", long: false },
      { kind: "hunt", mode: "readonly" },
      { est_duration_min: 5 },
    ]
    for (const request of shortRequests) {
      const result = rankBoxes([only], { ...request, reserved_free_boxes: 1, now_ms: NOW })
      expect(result.ranked.map((r) => r.box_key)).toEqual(["only"])
    }
  })
})

/* ------------------------------------------------------------------ */
/* Box sizes (small / large).                                          */
/* ------------------------------------------------------------------ */

function sizedBox(id: number, key: string, cores: number, ramGiB: number, over: Partial<BoxRow> = {}): BoxCandidate {
  return cand(
    box({ id, key, name: key, cores, ram_bytes: ramGiB * GIB, ...over }),
    sample({ box_id: id, mem_total: ramGiB * GIB, mem_avail: ramGiB * GIB * 0.7 }),
  )
}

describe("box size classification", () => {
  test("classifies hardware at the cores/RAM thresholds", () => {
    expect(classifyBoxSize(4, 8 * GIB)).toBe("small")
    expect(classifyBoxSize(4, 16 * GIB)).toBe("small")
    expect(classifyBoxSize(8, 16 * GIB)).toBe("large")
    // 15.6 GiB of usable RAM still counts as a nominal 16 GiB large box.
    expect(classifyBoxSize(8, 15.6 * GIB)).toBe("large")
    expect(classifyBoxSize(10, 16 * GIB)).toBe("large")
    expect(classifyBoxSize(null, null)).toBe("small")
    expect(classifyBoxSize(undefined, 64 * GIB)).toBe("small")
    expect(classifyBoxSize(16, undefined)).toBe("small")
  })

  test("resolves a request's needed size", () => {
    expect(resolveRequestSize({ size: "large" })).toBe("large")
    expect(resolveRequestSize({ est_cores: 5 })).toBe("large")
    expect(resolveRequestSize({ est_ram_mb: 6001 })).toBe("large")
    expect(resolveRequestSize({ est_cores: 4 })).toBe("small")
    expect(resolveRequestSize({ est_ram_mb: 6000 })).toBe("small")
    expect(resolveRequestSize({})).toBe("small")
  })
})

describe("box size placement", () => {
  test("a small request prefers a free small box over a large one, even with higher repo affinity", () => {
    const smallBox = sizedBox(61, "small-free", 4, 8)
    const largeExact = cand(
      box({ id: 62, key: "large-exact", name: "large-exact", cores: 8, ram_bytes: 16 * GIB }),
      sample({ box_id: 62, mem_total: 16 * GIB }),
      [alphaExact],
    )

    const result = rankBoxes([largeExact, smallBox], { repos: [reqs[0]], now_ms: NOW })
    expect(result.ranked.map((r) => r.box_key)).toEqual(["small-free", "large-exact"])
    expect(result.ranked[0].size).toBe("small")
    expect(result.ranked[1].size).toBe("large")
    // The small box wins on size even though the large one has 4-tier coverage.
    expect(result.ranked[0].coverage[0]).toBe(0)
    expect(result.ranked[1].coverage[0]).toBe(1)
  })

  test("a small request falls back to a large box only when no large request waits", () => {
    const large = sizedBox(63, "large-free", 8, 16)

    const fallback = rankBoxes([large], { kind: "test", now_ms: NOW })
    expect(fallback.ranked.map((r) => r.box_key)).toEqual(["large-free"])

    const held = rankBoxes([large], { kind: "test", large_waiter_pending: true, now_ms: NOW })
    expect(held.ranked).toHaveLength(0)
    expect(held.excluded).toContainEqual({
      box_key: "large-free",
      reason: "large box held for waiting large request",
    })
  })

  test("a large request never lands on a small box and never falls back", () => {
    const fleet = [sizedBox(64, "small-a", 4, 8), sizedBox(65, "large-a", 8, 16)]

    for (const request of [{ size: "large" as const }, { est_cores: 5 }, { est_ram_mb: 6001 }]) {
      const result = rankBoxes(fleet, { ...request, now_ms: NOW })
      expect(result.ranked.map((r) => r.box_key)).toEqual(["large-a"])
      expect(result.excluded).toContainEqual({
        box_key: "small-a",
        reason: "box is small (request requires large)",
      })
    }

    const onlySmall = rankBoxes([sizedBox(66, "small-only", 4, 8)], { size: "large", now_ms: NOW })
    expect(onlySmall.ranked).toHaveLength(0)
    expect(onlySmall.excluded).toEqual([{ box_key: "small-only", reason: "box is small (request requires large)" }])
  })
})

describe("pinned hardware fail-fast", () => {
  test("formats real box hardware, using probed total RAM", () => {
    expect(formatBoxHardware(box({ cores: 4, ram_bytes: 8 * GIB }), null)).toBe("4 cores, 8 GB")
    expect(
      formatBoxHardware(box({ cores: 8, ram_bytes: 16 * GIB }), sample({ mem_total: 15.6 * GIB })),
    ).toBe("8 cores, 15.6 GB")
  })

  test("summarizes why a request needs a large box", () => {
    expect(describeLargeNeed({ size: "large" })).toBe('size: "large"')
    expect(describeLargeNeed({ est_cores: 8, est_ram_mb: 12000 })).toBe("est_cores 8, est_ram_mb 12000")
  })

  test("reports permanent mismatches but not transient ones", () => {
    const small = sizedBox(101, "worker-1", 4, 8)
    const large = sizedBox(102, "worker-large", 8, 16)

    expect(pinnedUnsatisfiableReason([small], { box: "worker-1", size: "large" })).toContain("worker-1 is small")
    expect(pinnedUnsatisfiableReason([large], { box: "worker-large", est_cores: 16 })).toContain(
      "needs est_cores 16",
    )
    expect(pinnedUnsatisfiableReason([small], { box: "worker-1" })).toBeNull()
    expect(pinnedUnsatisfiableReason([small], { box: "gone" })).toBe("gone is not a registered box")
    expect(pinnedUnsatisfiableReason([small], { box: "local" })).toBe(
      "local is the master box and is never selectable",
    )

    // The ranker itself refuses the same pinned request with the hardware named.
    const pinned = rankBoxes([large], { box: "worker-large", est_cores: 16, now_ms: NOW })
    expect(pinned.ranked).toHaveLength(0)
    expect(pinned.excluded[0].reason).toContain("8 cores")
    expect(pinned.excluded[0].reason).toContain("requires est_cores 16")
  })
})

describe("per-size reserved capacity", () => {
  test("long work is blocked per size and may fall back to the other size", () => {
    const fleet = [sizedBox(70, "s1", 4, 8), sizedBox(71, "l1", 8, 16), sizedBox(72, "l2", 8, 16)]

    // freeSmall = 1 <= 1 reserved, freeLarge = 2 > 1.
    const longSmall = rankBoxes(fleet, { kind: "hunt", reserved_free_boxes: 1, now_ms: NOW })
    expect(longSmall.ranked.map((r) => r.box_key)).toEqual(["l1", "l2"])
    expect(longSmall.excluded).toContainEqual({
      box_key: "s1",
      reason: "reserved for short work (1 free small <= 1 reserved)",
    })

    // freeLarge = 1 <= 1: the only large box is reserved for short work.
    const longLarge = rankBoxes([sizedBox(73, "l3", 8, 16)], {
      size: "large",
      kind: "hunt",
      reserved_free_boxes: 1,
      now_ms: NOW,
    })
    expect(longLarge.ranked).toHaveLength(0)
    expect(longLarge.excluded).toEqual([
      { box_key: "l3", reason: "reserved for short work (1 free large <= 1 reserved)" },
    ])
  })

  test("when both sizes sit on the reserve a long request gets neither", () => {
    const fleet = [sizedBox(74, "s2", 4, 8), sizedBox(75, "l4", 8, 16)]
    const result = rankBoxes(fleet, { kind: "hunt", reserved_free_boxes: 1, now_ms: NOW })
    expect(result.ranked).toHaveLength(0)
    expect(result.excluded).toContainEqual({
      box_key: "s2",
      reason: "reserved for short work (1 free small <= 1 reserved)",
    })
    expect(result.excluded).toContainEqual({
      box_key: "l4",
      reason: "reserved for short work (1 free large <= 1 reserved)",
    })
  })

  test("countFreeWorkersBySize ignores the request's size and pin", () => {
    const fleet = [
      sizedBox(76, "s3", 4, 8),
      sizedBox(77, "l5", 8, 16),
      cand(box({ id: 78, key: "busy", cores: 8, ram_bytes: 16 * GIB }), sample({ box_id: 78 }), [], [
        task({ id: "busy-78", box_id: 78, box_key: "busy", mode: "exclusive" }),
      ]),
    ]
    const pinnedLarge: PickRequest = { size: "large", box: "s3" }
    expect(countFreeWorkersBySize(fleet, pinnedLarge, NOW)).toEqual({ small: 1, large: 1 })
  })
})
