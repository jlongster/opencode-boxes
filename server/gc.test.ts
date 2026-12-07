import { describe, expect, test } from "bun:test"
import {
  chmodSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  realpathSync,
  rmSync,
  utimesSync,
  writeFileSync,
} from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import {
  buildWorktreeListScript,
  buildWorktreeRemoveScript,
  parseWorktreeList,
  parseWorktreeRemoveOutput,
  planBoxClean,
} from "./gc.ts"
import type { ScannedWorktree } from "./gc.ts"
import type { CheckoutRow } from "./types.ts"

const MIN = 60_000
const HOUR = 60 * MIN
const GIB = 1024 ** 3
const NOW = 1_800_000_000_000
const WT_ROOT = "/home/tester/projects/zz_worktrees"
const COMMON = "/home/tester/projects/opencode/.git"

function entry(path: string, over: Partial<ScannedWorktree> = {}): ScannedWorktree {
  return {
    path,
    mtimeMs: NOW - 24 * HOUR,
    hasGitFile: true,
    commonGitDir: COMMON,
    headSha: "a".repeat(40),
    dirty: false,
    inUseByProcess: false,
    headInCommonRefs: true,
    ...over,
  }
}

function checkout(path: string, over: Partial<CheckoutRow> = {}): CheckoutRow {
  return {
    box_id: 1,
    path,
    common_git_dir: COMMON,
    repo_slug: "anomalyco/opencode",
    remote_url: "git@github.com:anomalyco/opencode.git",
    branch: "dev",
    head_sha: null,
    dirty: 0,
    dirty_count: 0,
    is_worktree: 1,
    owner_session: null,
    last_used_at_ms: null,
    checked_at_ms: NOW,
    ...over,
  }
}

function plan(overrides: Partial<Parameters<typeof planBoxClean>[0]>) {
  return planBoxClean({
    wtRoot: WT_ROOT,
    entries: [],
    checkoutsByPath: new Map(),
    activeLockedPaths: new Set(),
    activeTaskIds: new Set(),
    taskMetaByPath: new Map(),
    diskFreeBytes: null,
    nowMs: NOW,
    ...overrides,
  })
}

function itemFor(items: ReturnType<typeof plan>["items"], path: string) {
  const found = items.find((item) => item.path === path)
  if (!found) throw new Error(`no item for ${path}`)
  return found
}

function runSh(script: string): string {
  const proc = Bun.spawnSync(["/bin/sh", "-c", script], { stdout: "pipe", stderr: "pipe" })
  const stderr = new TextDecoder().decode(proc.stderr)
  if (proc.exitCode !== 0) throw new Error(`sh exited ${proc.exitCode}: ${stderr}`)
  return new TextDecoder().decode(proc.stdout)
}

describe("parseWorktreeList", () => {
  test("parses disk, root and worktree records", () => {
    const text = [
      "DISK\t123456789",
      `WT_ROOT\t${WT_ROOT}`,
      `WT\t${WT_ROOT}/anomalyco__opencode--tsk_abc123\t1700000000\t1\t${COMMON}\tdeadbeef\t1\t0\t1`,
      `WT\t${WT_ROOT}/broken--tsk_def456\t1700000001\t0\t\t\t0\t0\t0`,
    ].join("\n")

    const parsed = parseWorktreeList(text)

    expect(parsed.diskFreeBytes).toBe(123456789)
    expect(parsed.wtRoot).toBe(WT_ROOT)
    expect(parsed.entries).toHaveLength(2)

    const first = parsed.entries[0]
    expect(first.path).toBe(`${WT_ROOT}/anomalyco__opencode--tsk_abc123`)
    expect(first.mtimeMs).toBe(1_700_000_000_000)
    expect(first.hasGitFile).toBe(true)
    expect(first.commonGitDir).toBe(COMMON)
    expect(first.headSha).toBe("deadbeef")
    expect(first.dirty).toBe(true)
    expect(first.inUseByProcess).toBe(false)
    expect(first.headInCommonRefs).toBe(true)

    const second = parsed.entries[1]
    expect(second.hasGitFile).toBe(false)
    expect(second.commonGitDir).toBeNull()
    expect(second.headSha).toBeNull()
    expect(second.dirty).toBe(false)
    expect(second.headInCommonRefs).toBe(false)
  })

  test("survives garbage and empty input", () => {
    expect(parseWorktreeList("")).toEqual({ wtRoot: null, diskFreeBytes: null, entries: [] })
    expect(parseWorktreeList("nonsense\nDISK\tnot-a-number\nWT\tonly\tthree")).toEqual({
      wtRoot: null,
      diskFreeBytes: null,
      entries: [],
    })
  })

  test("deduplicates repeated worktree paths", () => {
    const line = `WT\t${WT_ROOT}/repo--tsk_aaa\t1700000000\t1\t${COMMON}\thead\t0\t0\t0`
    const parsed = parseWorktreeList(`${line}\n${line}`)
    expect(parsed.entries).toHaveLength(1)
  })
})

describe("parseWorktreeRemoveOutput", () => {
  test("parses removals, proc skips, cache eviction and disk delta", () => {
    const text = [
      "DISK_BEFORE\t100000",
      "REMOVED\t/a/one",
      "REMOVED\t/a/one",
      "REMOVED\t/a/two",
      "SKIP_PROC\t/a/three",
      "CACHES_EVICTED\t1",
      "DISK_AFTER\t175000",
    ].join("\n")

    const parsed = parseWorktreeRemoveOutput(text)

    expect(parsed.removed).toEqual(["/a/one", "/a/two"])
    expect(parsed.skippedProc).toEqual(["/a/three"])
    expect(parsed.cachesEvicted).toBe(true)
    expect(parsed.diskFreeBefore).toBe(100000)
    expect(parsed.diskFreeAfter).toBe(175000)
    // DISK_BEFORE/DISK_AFTER are *free* bytes from `df -Pk` column 4, so
    // deleting files increases the free space and the delta is after - before.
    expect(parsed.bytesReclaimed).toBe(75000)
  })

  test("reclaims the increase in free space and clamps shrinking free space to zero", () => {
    const freed = parseWorktreeRemoveOutput("DISK_BEFORE\t1000\nDISK_AFTER\t2500")
    expect(freed.diskFreeBefore).toBe(1000)
    expect(freed.diskFreeAfter).toBe(2500)
    expect(freed.bytesReclaimed).toBe(1500)

    const shrank = parseWorktreeRemoveOutput("DISK_BEFORE\t2500\nDISK_AFTER\t2000")
    expect(shrank.diskFreeBefore).toBe(2500)
    expect(shrank.diskFreeAfter).toBe(2000)
    expect(shrank.bytesReclaimed).toBe(0)
  })

  test("returns nulls when the disk records are missing", () => {
    const parsed = parseWorktreeRemoveOutput("REMOVED\t/a/one")
    expect(parsed.diskFreeBefore).toBeNull()
    expect(parsed.diskFreeAfter).toBeNull()
    expect(parsed.bytesReclaimed).toBeNull()
    expect(parsed.cachesEvicted).toBe(false)
    expect(parseWorktreeRemoveOutput("").removed).toEqual([])
  })
})

describe("planBoxClean active guards", () => {
  test("active lock, active tsk id and active process are skipped even with force", () => {
    const locked = `${WT_ROOT}/locked--tsk_aaa`
    const activeTask = `${WT_ROOT}/task--tsk_bbb`
    const busy = `${WT_ROOT}/busy--tsk_ccc`

    const result = plan({
      entries: [
        entry(locked, { mtimeMs: NOW - 30 * 24 * HOUR }),
        entry(activeTask, { mtimeMs: NOW - 30 * 24 * HOUR }),
        entry(busy, { mtimeMs: NOW - 30 * 24 * HOUR, inUseByProcess: true }),
      ],
      activeLockedPaths: new Set([locked]),
      activeTaskIds: new Set(["tsk_bbb"]),
      diskFreeBytes: 100 * GIB,
      force: true,
    })

    expect(itemFor(result.items, locked).reason).toBe("active_lock")
    expect(itemFor(result.items, activeTask).reason).toBe("active_task_id")
    expect(itemFor(result.items, busy).reason).toBe("active_process")
    expect(result.items.every((item) => item.action === "skip")).toBe(true)
    expect(result.toRemove).toEqual([])
  })

  test("an active task id found only in task metadata is still guarded", () => {
    const path = `${WT_ROOT}/unmarked--plain`
    const result = plan({
      entries: [entry(path, { mtimeMs: NOW - 30 * 24 * HOUR })],
      taskMetaByPath: new Map([
        [path, { taskId: "tsk_metadata", targetCommit: null, status: "running", endedAtMs: null }],
      ]),
      activeTaskIds: new Set(["tsk_metadata"]),
      force: true,
    })

    expect(itemFor(result.items, path).reason).toBe("active_task_id")
  })
})

describe("planBoxClean unpushed detection", () => {
  test("bundle-synced HEAD matching targetCommit is not unpushed", () => {
    const synced = `${WT_ROOT}/anomalyco__opencode--tsk_cafe1`
    const head = "abcdef1234567890abcdef1234567890abcdef12"

    const result = plan({
      entries: [
        entry(synced, {
          headSha: head,
          headInCommonRefs: false,
          mtimeMs: NOW - 7 * HOUR,
        }),
      ],
      taskMetaByPath: new Map([
        [
          synced,
          {
            taskId: "tsk_cafe1",
            targetCommit: "ABCDEF1",
            status: "done" as const,
            endedAtMs: null,
          },
        ],
      ]),
      diskFreeBytes: null,
    })

    const item = itemFor(result.items, synced)
    expect(item.unpushed).toBe(false)
    expect(item.action).toBe("remove")
    expect(result.toRemove.map((wt) => wt.path)).toEqual([synced])
  })

  test("HEAD reachable from a common ref is not unpushed", () => {
    const path = `${WT_ROOT}/anomalyco__opencode--tsk_cafe2`
    const result = plan({
      entries: [
        entry(path, {
          headSha: "1234567890abcdef1234567890abcdef12345678",
          headInCommonRefs: true,
          mtimeMs: NOW - 7 * HOUR,
        }),
      ],
      diskFreeBytes: null,
    })

    expect(itemFor(result.items, path).unpushed).toBe(false)
    expect(result.toRemove).toHaveLength(1)
  })

  test("agent-created commit absent from common refs is unpushed and held", () => {
    const path = `${WT_ROOT}/anomalyco__opencode--tsk_bad1`
    const result = plan({
      entries: [
        entry(path, {
          headSha: "9999999999999999999999999999999999999999",
          headInCommonRefs: false,
          mtimeMs: NOW - 7 * HOUR,
        }),
      ],
      taskMetaByPath: new Map([
        [
          path,
          {
            taskId: "tsk_bad1",
            targetCommit: "abcdef1234567890abcdef1234567890abcdef12",
            status: "done" as const,
            endedAtMs: null,
          },
        ],
      ]),
      diskFreeBytes: null,
    })

    const item = itemFor(result.items, path)
    expect(item.unpushed).toBe(true)
    expect(item.action).toBe("skip")
    expect(item.reason).toBe("unpushed")
    expect(result.toRemove).toEqual([])

    const forced = plan({
      entries: [
        entry(path, {
          headSha: "9999999999999999999999999999999999999999",
          headInCommonRefs: false,
          mtimeMs: NOW - 7 * HOUR,
        }),
      ],
      taskMetaByPath: new Map([
        [
          path,
          {
            taskId: "tsk_bad1",
            targetCommit: "abcdef1234567890abcdef1234567890abcdef12",
            status: "done" as const,
            endedAtMs: null,
          },
        ],
      ]),
      force: true,
    })
    expect(forced.toRemove.map((wt) => wt.path)).toEqual([path])
  })
})

describe("planBoxClean warm keep", () => {
  const older = `${WT_ROOT}/anomalyco__opencode--tsk_0101`
  const newer = `${WT_ROOT}/anomalyco__opencode--tsk_0202`

  test("keeps the most recently used clean worktree per repo at 22 GiB", () => {
    const result = plan({
      entries: [
        entry(older, { mtimeMs: NOW - 8 * HOUR }),
        entry(newer, { mtimeMs: NOW - 7 * HOUR }),
      ],
      diskFreeBytes: 22 * GIB,
    })

    expect(itemFor(result.items, newer).reason).toBe("warm_keep")
    expect(itemFor(result.items, older).action).toBe("remove")
    expect(result.toRemove.map((wt) => wt.path)).toEqual([older])
  })

  test("does not warm-keep below 22 GiB", () => {
    const result = plan({
      entries: [
        entry(older, { mtimeMs: NOW - 8 * HOUR }),
        entry(newer, { mtimeMs: NOW - 7 * HOUR }),
      ],
      diskFreeBytes: 22 * GIB - 1,
    })

    expect(result.items.every((item) => item.action === "remove")).toBe(true)
    expect(result.toRemove.map((wt) => wt.path)).toEqual([older, newer])
  })

  test("does not warm-keep in low disk mode or with force", () => {
    for (const extra of [{ lowDisk: true }, { force: true }] as const) {
      const result = plan({
        entries: [
          entry(older, { mtimeMs: NOW - 8 * HOUR }),
          entry(newer, { mtimeMs: NOW - 7 * HOUR }),
        ],
        diskFreeBytes: 100 * GIB,
        ...extra,
      })
      expect(result.items.every((item) => item.action === "remove")).toBe(true)
    }
  })
})

describe("planBoxClean low disk", () => {
  test("uses the 10 minute cooldown and removes oldest-use first", () => {
    const old = `${WT_ROOT}/anomalyco__opencode--tsk_0a0a`
    const mid = `${WT_ROOT}/anomalyco__opencode--tsk_0b0b`
    const young = `${WT_ROOT}/anomalyco__opencode--tsk_0c0c`
    const fresh = `${WT_ROOT}/anomalyco__opencode--tsk_0d0d`

    const result = plan({
      entries: [
        entry(old, { mtimeMs: NOW - 30 * MIN }),
        entry(mid, { mtimeMs: NOW - 20 * MIN }),
        entry(young, { mtimeMs: NOW - 15 * MIN }),
        entry(fresh, { mtimeMs: NOW - 5 * MIN }),
      ],
      lowDisk: true,
      diskFreeBytes: 1 * GIB,
    })

    expect(itemFor(result.items, fresh).reason).toBe("within_grace")
    expect(itemFor(result.items, young).action).toBe("remove")
    expect(result.toRemove.map((wt) => wt.path)).toEqual([old, mid, young])
  })

  test("normal mode uses the six hour TTL", () => {
    const path = `${WT_ROOT}/anomalyco__opencode--tsk_0e0e`
    const result = plan({
      entries: [entry(path, { mtimeMs: NOW - 5 * HOUR })],
      olderThanMs: 6 * HOUR,
    })
    expect(itemFor(result.items, path).reason).toBe("within_grace")

    const old = plan({
      entries: [entry(path, { mtimeMs: NOW - 7 * HOUR })],
      olderThanMs: 6 * HOUR,
    })
    expect(old.toRemove.map((wt) => wt.path)).toEqual([path])
  })
})

describe("planBoxClean broken worktrees", () => {
  test("an orphaned directory is removed after the short cooldown, even in normal mode", () => {
    const orphan = `${WT_ROOT}/garbage--tsk_0f0f`
    const fresh = `${WT_ROOT}/fresh-garbage--tsk_1a1a`

    const result = plan({
      entries: [
        entry(orphan, {
          hasGitFile: false,
          commonGitDir: null,
          headSha: null,
          headInCommonRefs: false,
          mtimeMs: NOW - 30 * MIN,
        }),
        entry(fresh, {
          hasGitFile: false,
          commonGitDir: null,
          headSha: null,
          headInCommonRefs: false,
          mtimeMs: NOW - 5 * MIN,
        }),
      ],
      diskFreeBytes: 100 * GIB,
    })

    expect(itemFor(result.items, fresh).reason).toBe("within_grace")
    expect(result.toRemove.map((wt) => wt.path)).toEqual([orphan])
  })
})

describe("planBoxClean containment and filters", () => {
  test("rejects paths outside the managed root", () => {
    const inside = `${WT_ROOT}/inside--tsk_2b2b`
    const outside = "/home/tester/projects/other--tsk_2c2c"

    const result = plan({
      entries: [entry(inside), entry(outside), entry(WT_ROOT)],
      force: true,
    })

    expect(itemFor(result.items, outside).reason).toBe("outside_managed_root")
    expect(itemFor(result.items, WT_ROOT).reason).toBe("outside_managed_root")
    expect(result.toRemove.map((wt) => wt.path)).toEqual([inside])

    const noRoot = plan({ wtRoot: null, entries: [entry(inside)], force: true })
    expect(itemFor(noRoot.items, inside).reason).toBe("outside_managed_root")
    expect(noRoot.toRemove).toEqual([])
  })

  test("repo filter skips other repos and derives slug from the folder name", () => {
    const keep = `${WT_ROOT}/anomalyco__opencode--tsk_3a3a`
    const other = `${WT_ROOT}/someone__else--tsk_3b3b`

    const result = plan({
      entries: [entry(keep), entry(other)],
      repoFilter: "anomalyco/opencode",
    })

    const kept = itemFor(result.items, keep)
    expect(kept.repo_slug).toBe("anomalyco/opencode")
    expect(kept.action).toBe("remove")
    expect(itemFor(result.items, other).reason).toBe("repo_filter")
    expect(result.toRemove.map((wt) => wt.path)).toEqual([keep])
  })

  test("checkout rows refine repo identity, timestamps and common dirs", () => {
    const path = `${WT_ROOT}/whatever--tsk_4a4a`
    const result = plan({
      entries: [entry(path, { mtimeMs: NOW - 7 * HOUR })],
      checkoutsByPath: new Map([
        [path, checkout(path, { repo_slug: "SomeOrg/SomeRepo", last_used_at_ms: NOW - 7 * HOUR })],
      ]),
    })

    expect(itemFor(result.items, path).repo_slug).toBe("someorg/somerepo")
    expect(result.toRemove).toHaveLength(1)
    expect(result.commonDirs).toEqual([COMMON])
  })
})

describe("scripts on a real managed worktree", () => {
  test("scans and removes a read-only dummy worktree but never outside it", () => {
    const root = mkdtempSync(join(tmpdir(), "machines-gc-"))
    try {
      const wtRoot = join(root, "zz_worktrees")
      const target = join(wtRoot, "anomalyco__opencode--tsk_abc123")
      mkdirSync(join(target, "crates", "foo"), { recursive: true })
      writeFileSync(join(target, "Cargo.toml"), "[workspace]\n")
      writeFileSync(join(target, "readonly.txt"), "locked")
      chmodSync(join(target, "readonly.txt"), 0o444)

      const listText = runSh(buildWorktreeListScript(root))
      const listed = parseWorktreeList(listText)

      expect(listed.wtRoot).toBe(realpathSync(wtRoot))
      expect(listed.diskFreeBytes).toBeGreaterThan(0)
      expect(listed.entries).toHaveLength(1)

      const scanned = listed.entries[0]
      expect(scanned.path).toBe(realpathSync(target))
      expect(scanned.hasGitFile).toBe(false)
      expect(scanned.commonGitDir).toBeNull()
      expect(scanned.headSha).toBeNull()
      expect(scanned.dirty).toBe(false)
      expect(scanned.inUseByProcess).toBe(false)
      expect(scanned.headInCommonRefs).toBe(false)

      const sentinel = join(root, "keep-me")
      mkdirSync(sentinel)
      writeFileSync(join(sentinel, "file.txt"), "keep")

      const removeText = runSh(
        buildWorktreeRemoveScript(root, [scanned.path, sentinel], [], {}),
      )
      const removed = parseWorktreeRemoveOutput(removeText)

      expect(removed.removed).toEqual([scanned.path])
      expect(removed.skippedProc).toEqual([])
      expect(removed.cachesEvicted).toBe(false)
      expect(removed.diskFreeBefore).toBeGreaterThan(0)
      expect(removed.diskFreeAfter).toBeGreaterThan(0)
      expect(removed.bytesReclaimed).not.toBeNull()
      expect(existsSync(scanned.path)).toBe(false)
      expect(existsSync(sentinel)).toBe(true)
      expect(existsSync(join(sentinel, "file.txt"))).toBe(true)
    } finally {
      rmSync(root, { recursive: true, force: true })
    }
  })

  test("sweeps stale .gc leftovers that are older than ten minutes", () => {
    const root = mkdtempSync(join(tmpdir(), "machines-gc-stale-"))
    try {
      const wtRoot = join(root, "zz_worktrees")
      const stale = join(wtRoot, "leftover--tsk_aaa111.gc.999")
      const recent = join(wtRoot, "leftover--tsk_bbb222.gc.1000")
      mkdirSync(join(stale, "sub"), { recursive: true })
      mkdirSync(recent, { recursive: true })
      writeFileSync(join(stale, "sub", "readonly.txt"), "locked")
      chmodSync(join(stale, "sub", "readonly.txt"), 0o444)

      const oldSeconds = Math.floor(Date.now() / 1000) - 3600
      utimesSync(stale, oldSeconds, oldSeconds)

      const removeText = runSh(buildWorktreeRemoveScript(root, [], [], {}))
      const removed = parseWorktreeRemoveOutput(removeText)

      expect(removed.removed).toEqual([])
      expect(existsSync(stale)).toBe(false)
      expect(existsSync(recent)).toBe(true)
    } finally {
      rmSync(root, { recursive: true, force: true })
    }
  })
})