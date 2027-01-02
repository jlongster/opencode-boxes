import { execFileSync } from "node:child_process"
import { mkdtempSync, realpathSync, rmSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { describe, expect, test } from "bun:test"
import {
  buildTierBScript,
  cpuPercent,
  normalizeRepoSlug,
  parseTierA,
  parseTierB,
  TIER_A_SCRIPT,
} from "./probes.ts"
import type { TierBEntry } from "./probes.ts"

function runSh(script: string): string {
  const proc = Bun.spawnSync(["/bin/sh", "-c", script], { stdout: "pipe", stderr: "pipe" })
  const stderr = new TextDecoder().decode(proc.stderr)
  if (proc.exitCode !== 0) throw new Error(`sh exited ${proc.exitCode}: ${stderr}`)
  return new TextDecoder().decode(proc.stdout)
}

describe("Tier A", () => {
  test("TIER_A_SCRIPT runs on this host and parses", () => {
    const result = parseTierA(runSh(TIER_A_SCRIPT))

    expect(result.os).toBeTruthy()
    expect(result.homeDir).toBeTruthy()
    expect(result.homeDir).toMatch(/^\//)
    expect(result.cores).toBeGreaterThan(0)
    expect(result.load1).toBeGreaterThanOrEqual(0)
    expect(result.memTotal).toBeGreaterThan(0)
    expect(result.memAvail).toBeGreaterThan(0)
    expect(result.diskFree).toBeGreaterThan(0)
    expect(result.extClaims).toBeGreaterThanOrEqual(0)
  })

  test("parses a full macOS sample", () => {
    const text = [
      "os=Darwin",
      "arch=arm64",
      "cores=10",
      "load1=2.10",
      "load5=2.40",
      "load15=2.55",
      "mem_total=17179869184",
      "mem_used=8589934592",
      "mem_avail=8589934592",
      "pressure=2",
      "uptime=98765",
      "cpu_percent=42.5",
      "boot_id=1700000000",
      "machine_uid=8A3C2F10-1234-5678-9ABC-DEF012345678",
      "disk_total=994662584320",
      "disk_free=512110190592",
      "ext_claims=3",
    ].join("\n")

    const result = parseTierA(text)
    expect(result.os).toBe("Darwin")
    expect(result.arch).toBe("arm64")
    expect(result.cores).toBe(10)
    expect(result.load1).toBe(2.1)
    expect(result.load5).toBe(2.4)
    expect(result.load15).toBe(2.55)
    expect(result.memTotal).toBe(17179869184)
    expect(result.memUsed).toBe(8589934592)
    expect(result.memAvail).toBe(8589934592)
    expect(result.pressure).toBe("warning")
    expect(result.uptime).toBe(98765)
    expect(result.cpuPercent).toBe(42.5)
    expect(result.bootId).toBe("1700000000")
    expect(result.machineUid).toBe("8A3C2F10-1234-5678-9ABC-DEF012345678")
    expect(result.diskTotal).toBe(994662584320)
    expect(result.diskFree).toBe(512110190592)
    expect(result.extClaims).toBe(3)
    expect(result.psiSome).toBeUndefined()
  })

  test("parses the canonical home directory", () => {
    expect(parseTierA("home=/Users/alice").homeDir).toBe("/Users/alice")
    expect(parseTierA("home=/root\ncores=4\n").homeDir).toBe("/root")
    // Empty values never make it out of the key=value scan.
    expect(parseTierA("home=\ncores=4").homeDir).toBeUndefined()
    expect(parseTierA("cores=4").homeDir).toBeUndefined()
  })

  test("maps every Darwin pressure level", () => {
    expect(parseTierA("pressure=1").pressure).toBe("normal")
    expect(parseTierA("pressure=2").pressure).toBe("warning")
    expect(parseTierA("pressure=4").pressure).toBe("critical")
    expect(parseTierA("pressure=3").pressure).toBeUndefined()
    expect(parseTierA("pressure=high").pressure).toBeUndefined()
  })

  test("drops garbage, negatives and malformed values", () => {
    expect(parseTierA("")).toEqual({})
    expect(parseTierA("garbage\n=\n=orphan\nnot a sample")).toEqual({})

    const malformed = parseTierA(
      [
        "cores=abc",
        "load1=-3",
        "load5=NaN",
        "mem_total=Infinity",
        "mem_used=-1",
        "uptime=-5",
        "cpu_active=1.5",
        "disk_free=-9",
        "ext_claims=1.5",
        "psi_some=Infinity",
        "boot_id=",
      ].join("\n"),
    )
    expect(malformed).toEqual({})
  })

  test("ignores unknown keys and fills missing memory fields", () => {
    const result = parseTierA("os=Linux\nbogus=1\ncores=8.0\nmem_total=1000\nmem_used=250\ndisk_free=0\n")
    expect(result.os).toBe("Linux")
    expect(result.cores).toBe(8)
    expect(result.memTotal).toBe(1000)
    expect(result.memUsed).toBe(250)
    expect(result.memAvail).toBe(750)
    expect(result.diskFree).toBe(0)
    expect((result as Record<string, unknown>).bogus).toBeUndefined()

    const availOnly = parseTierA("mem_total=1000\nmem_avail=900")
    expect(availOnly.memUsed).toBe(100)
    // Never let the derived value go negative.
    const overUsed = parseTierA("mem_total=1000\nmem_used=5000")
    expect(overUsed.memAvail).toBe(0)
  })
})

describe("cpuPercent", () => {
  const at = 1_000_000

  test("computes the busy share of the tick delta", () => {
    expect(cpuPercent(undefined, { at, active: 0, total: 0 })).toBeUndefined()
    expect(
      cpuPercent({ at, active: 100, total: 1000 }, { at: at + 15_000, active: 250, total: 1600 }),
    ).toBeCloseTo(25)
  })

  test("rejects stale baselines", () => {
    const prev = { at, active: 0, total: 100 }
    expect(cpuPercent(prev, { at: at + 120_001, active: 10, total: 200 })).toBeUndefined()
    // Exactly the maximum age is still usable.
    expect(cpuPercent(prev, { at: at + 120_000, active: 10, total: 200 })).toBeCloseTo(10)
  })

  test("rejects reboot, backwards counters and backwards clocks", () => {
    expect(
      cpuPercent({ at, active: 500, total: 1000 }, { at: at + 1000, active: 10, total: 20 }),
    ).toBeUndefined()
    expect(
      cpuPercent({ at, active: 500, total: 1000 }, { at: at + 1000, active: 400, total: 1200 }),
    ).toBeUndefined()
    expect(
      cpuPercent({ at, active: 10, total: 100 }, { at: at - 1, active: 20, total: 200 }),
    ).toBeUndefined()
    expect(
      cpuPercent({ at, active: 10, total: 100 }, { at, active: 20, total: 200 }),
    ).toBeUndefined()
  })

  test("clamps to 0..100 and rejects non-finite samples", () => {
    expect(
      cpuPercent({ at, active: 0, total: 100 }, { at: at + 1000, active: 500, total: 200 }),
    ).toBe(100)
    expect(
      cpuPercent({ at, active: 100, total: 100 }, { at: at + 1000, active: 100, total: 200 }),
    ).toBe(0)
    expect(
      cpuPercent({ at, active: Number.NaN, total: 100 }, { at: at + 1000, active: 10, total: 200 }),
    ).toBeUndefined()
  })
})

describe("Tier B", () => {
  const SHA = "0123456789abcdef0123456789abcdef01234567"
  const SHA2 = "fedcba9876543210fedcba9876543210fedcba98"

  function record(
    path: string,
    common: string,
    remote: string,
    branch: string,
    head: string,
    dirty: string,
    count: string,
    worktree: string,
  ): string {
    return ["REPO", path, common, remote, branch, head, dirty, count, worktree].join("\t")
  }

  test("targeted scan finds a clean checkout", () => {
    const root = mkdtempSync(join(tmpdir(), "boxes-probe-"))
    try {
      const git = (...args: string[]) => execFileSync("git", ["-C", root, ...args], { encoding: "utf8" }).trim()
      git("init", "-q")
      git("remote", "add", "origin", "https://github.com/example/fixture.git")
      git("-c", "user.name=Fixture", "-c", "user.email=test@example.invalid", "-c", "commit.gpgSign=false",
        "commit", "--allow-empty", "-qm", "fixture")
      const entries = parseTierB(runSh(buildTierBScript([root], root)))
      expect(entries).toHaveLength(1)
      const entry = entries[0]!
      expect(realpathSync(entry.path)).toBe(realpathSync(root))
      expect(entry.repo_slug).toBe("example/fixture")
      expect(entry.head_sha).toBe(git("rev-parse", "HEAD"))
      expect(entry.common_git_dir?.endsWith("/.git")).toBe(true)
      expect(entry.dirty).toBe(0)
      expect(entry.dirty_count).toBe(0)
      expect(entry.is_worktree).toBe(0)
    } finally {
      rmSync(root, { recursive: true, force: true })
    }
  })

  test("parses detached HEAD, unborn, worktrees, dirty counts, fallbacks and dedup", () => {
    const text = [
      "garbage line",
      record("/w/acme", "/w/acme/.git", "https://github.com/Acme/Tool.git", "main", SHA, "1", "3", "0"),
      record("/w/detached", "/w/detached/.git", "git@github.com:acme/detached.git", "", SHA2, "0", "0", "0"),
      record("/w/unborn", "/w/unborn/.git", "", "main", "UNBORN", "0", "0", "0"),
      record("/w/main-wt", "/w/main/.git", "ssh://git@github.com/acme/main.git", "feature/x", SHA, "1", "2", "1"),
      record("/w/LegacyRepo", "/w/LegacyRepo/.git", "", "master", SHA2, "0", "0", "0"),
      // Duplicate path: the first record wins, this one is ignored.
      record("/w/acme", "/w/acme/.git", "https://github.com/Acme/Tool.git", "other", SHA2, "0", "0", "0"),
      "REPO\ttoo\tfew",
      record("", "/x/.git", "", "main", SHA, "0", "0", "0"),
    ].join("\n")

    const entries = parseTierB(text)
    expect(entries).toHaveLength(5)
    const byPath = new Map(entries.map((entry) => [entry.path, entry]))

    const acme = byPath.get("/w/acme") as TierBEntry
    expect(acme.repo_slug).toBe("acme/tool")
    expect(acme.branch).toBe("main")
    expect(acme.head_sha).toBe(SHA)
    expect(acme.dirty).toBe(1)
    expect(acme.dirty_count).toBe(3)
    expect(acme.is_worktree).toBe(0)
    expect(acme.common_git_dir).toBe("/w/acme/.git")

    const detached = byPath.get("/w/detached") as TierBEntry
    expect(detached.branch).toBeNull()
    expect(detached.head_sha).toBe(SHA2)
    expect(detached.repo_slug).toBe("acme/detached")

    const unborn = byPath.get("/w/unborn") as TierBEntry
    expect(unborn.head_sha).toBeNull()
    expect(unborn.remote_url).toBeNull()
    expect(unborn.repo_slug).toBe("unborn")
    expect(unborn.branch).toBe("main")

    const worktree = byPath.get("/w/main-wt") as TierBEntry
    expect(worktree.is_worktree).toBe(1)
    expect(worktree.common_git_dir).toBe("/w/main/.git")
    expect(worktree.dirty).toBe(1)
    expect(worktree.dirty_count).toBe(2)
    expect(worktree.repo_slug).toBe("acme/main")

    const legacy = byPath.get("/w/LegacyRepo") as TierBEntry
    expect(legacy.repo_slug).toBe("legacyrepo")
    expect(legacy.remote_url).toBeNull()
    expect(legacy.head_sha).toBe(SHA2)
  })

  test("tolerates empty and malformed input", () => {
    expect(parseTierB("")).toEqual([])
    expect(parseTierB("REPO\tonly\tthree\tfields")).toEqual([])
    expect(parseTierB("not a record at all")).toEqual([])
  })

  test("builds quoted, defaulted and targeted scripts", () => {
    expect(buildTierBScript([])).toContain(`scan_root "$HOME/"'projects'`)
    expect(buildTierBScript(["  "])).toContain(`scan_root "$HOME/"'projects'`)
    expect(buildTierBScript(["/tmp/it's here"])).toContain("'/tmp/it'\\''s here'")

    const targeted = buildTierBScript(["/ignored"], "/tmp/target")
    expect(targeted).toContain("emit_repo '/tmp/target'")
    expect(targeted).not.toContain("/ignored")
  })
})

describe("normalizeRepoSlug", () => {
  test("handles SSH SCP syntax", () => {
    expect(normalizeRepoSlug("git@github.com:Owner/Repo.git")).toBe("owner/repo")
    expect(normalizeRepoSlug("git@github.com:Acme/Group/Repo")).toBe("acme/group/repo")
  })

  test("handles URLs, .git suffixes and trailing slashes", () => {
    expect(normalizeRepoSlug("https://github.com/anomalyco/opencode.git")).toBe("anomalyco/opencode")
    expect(normalizeRepoSlug("https://github.com/anomalyco/opencode/")).toBe("anomalyco/opencode")
    expect(normalizeRepoSlug("ssh://git@github.com/Owner/Repo")).toBe("owner/repo")
    expect(normalizeRepoSlug("ssh://git@github.com:22/Owner/Repo.git/")).toBe("owner/repo")
    expect(normalizeRepoSlug("https://gitlab.com/group/sub/repo.git")).toBe("group/sub/repo")
  })

  test("handles plain slugs and blanks", () => {
    expect(normalizeRepoSlug("Owner/Repo")).toBe("owner/repo")
    expect(normalizeRepoSlug("  Repo  ")).toBe("repo")
    expect(normalizeRepoSlug("")).toBe("")
    expect(normalizeRepoSlug("   ")).toBe("")
  })
})