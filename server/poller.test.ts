import { afterEach, describe, expect, test } from "bun:test"
import { copyFileSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, realpathSync, rmSync, writeFileSync } from "node:fs"
import { tmpdir } from "node:os"
import path from "node:path"
import { pathToFileURL } from "node:url"

import { registerToolHooks } from "../server.ts"
import { FleetDb } from "./db.ts"
import { __sharedBrokerHoldersForTests, __sharedBrokerRegistryForTests, createBroker, getSharedBroker } from "./poller.ts"
import type { BoxTransportRunner, PairedMachineInfo, ShellStatusInfo } from "./transport.ts"
import { DEFAULT_GRACE_SEC, POLL_STALL_AFTER_MS } from "./types.ts"
import type { PluginOptions } from "./types.ts"

const openDbs: FleetDb[] = []

function openDb(): FleetDb {
  const db = FleetDb.open(":memory:")
  openDbs.push(db)
  return db
}

afterEach(() => {
  while (openDbs.length > 0) {
    openDbs.pop()?.close()
  }
})

function defaultPairedMachines(): PairedMachineInfo[] {
  return [
    {
      id: "mac",
      status: {
        type: "online",
        os: "Darwin",
        arch: "arm64",
        version: "1.4.2",
        connection: { type: "direct", route: { path: "tailscale", rtt: 12 } },
      },
    },
    {
      id: "down",
      status: { type: "offline", os: "Linux", arch: "x64", version: "1.4.2" },
    },
  ]
}

function tierAOutput(key: string, uids?: Record<string, string>): string {
  const uid = uids?.[key] ?? "uid-" + key
  if (key === "mac") {
    return [
      "os=Darwin",
      "arch=arm64",
      "cores=10",
      "load1=1.2",
      "load5=1.0",
      "load15=0.8",
      "mem_total=34359738368",
      "mem_used=8589934592",
      "mem_avail=25769803776",
      "cpu_percent=12.5",
      "pressure=1",
      "boot_id=boot-mac",
      "machine_uid=" + uid,
      "disk_total=500000000000",
      "disk_free=300000000000",
      "ext_claims=0",
    ].join("\n")
  }
  return [
    "os=Linux",
    "arch=x86_64",
    "cores=8",
    "load1=0.4",
    "load5=0.3",
    "load15=0.2",
    "cpu_active=200",
    "cpu_total=2000",
    "mem_total=17179869184",
    "mem_avail=12884901888",
    "mem_used=4294967296",
    "psi_some=0.1",
    "psi_full=0.0",
    "boot_id=boot-" + key,
    "machine_uid=" + uid,
    "disk_total=400000000000",
    "disk_free=250000000000",
    "ext_claims=0",
  ].join("\n")
}

function repoLine(repoPath: string, slug: string, head = "abcdef1234567890"): string {
  return ["REPO", repoPath, repoPath + "/.git", "https://github.com/" + slug + ".git", "main", head, "0", "0", "0"].join(
    "\t",
  )
}

function tierBOutput(key: string): string {
  const repo = key === "builder" ? "acme/beta" : "acme/alpha"
  return repoLine("/home/me/projects/" + repo.split("/")[1], repo)
}

interface FakeTransportOptions {
  paired?: PairedMachineInfo[]
  failKeys?: Set<string>
  emptyKeys?: Set<string>
  hostname?: string
  uids?: Record<string, string>
}

function makeTransport(options: FakeTransportOptions = {}): {
  transport: BoxTransportRunner
  calls: Array<{ boxKey: string; script: string }>
} {
  const calls: Array<{ boxKey: string; script: string }> = []
  const transport: BoxTransportRunner = {
    async getServerInfo() {
      return { hostname: options.hostname ?? "fleet-host" }
    },
    async listPairedMachines() {
      return options.paired ?? defaultPairedMachines()
    },
    async runOnBox(box, script) {
      calls.push({ boxKey: box.key, script })
      if (options.failKeys?.has(box.key)) throw new Error("probe failed on " + box.key)
      if (script.includes("emit_repo")) return tierBOutput(box.key)
      if (options.emptyKeys?.has(box.key)) return ""
      return tierAOutput(box.key, options.uids)
    },
  }
  return { transport, calls }
}

function makeBroker(options: FakeTransportOptions = {}): {
  broker: ReturnType<typeof createBroker>
  db: FleetDb
  calls: Array<{ boxKey: string; script: string }>
} {
  const db = openDb()
  const fake = makeTransport(options)
  const broker = createBroker({ db, transport: fake.transport, poll: false })
  return { broker, db, calls: fake.calls }
}

describe("refresh", () => {
  test("discovers paired machines, probes Tier A and Tier B, and skips offline machines", async () => {
    const { broker, db, calls } = makeBroker()
    broker.register({
      key: "builder",
      name: "builder",
      transport: "ssh",
      address: "builder.example.ts.net",
      role: "worker",
      scan_roots: ["~/projects"],
    })

    const result = await broker.refresh({ repos: true })
    expect(result).toEqual({ probed: 3, errors: 0 })

    const local = db.getBox("local")
    const mac = db.getBox("mac")
    const down = db.getBox("down")
    expect(local).not.toBeNull()
    expect(mac).not.toBeNull()
    expect(down).not.toBeNull()

    // The online paired machine was discovered with its connection details.
    expect(mac?.transport).toBe("paired")
    expect(mac?.address).toBe("mac")
    expect(mac?.os).toBe("Darwin")
    expect(mac?.arch).toBe("arm64")
    expect(mac?.worker_version).toBe("1.4.2")
    expect(mac?.connection_type).toBe("direct")
    expect(mac?.connection_path).toBe("tailscale")
    expect(mac?.connection_rtt_ms).toBe(12)

    // Samples exist for every probed box, but never for the offline one.
    expect(db.getLatestSample(local!.id)?.load1).toBe(0.4)
    expect(db.getLatestSample(mac!.id)?.cpu_pct).toBe(12.5)
    expect(mac?.last_seen_ms).not.toBeNull()
    expect(db.getLatestSample(down!.id)).toBeNull()
    expect(down?.last_seen_ms).toBeNull()

    // Tier B inventory landed for local, mac and the SSH builder.
    expect(db.listCheckouts({ boxKey: "mac" }).map((c) => c.repo_slug)).toContain("acme/alpha")
    expect(db.listCheckouts({ boxKey: "builder" }).map((c) => c.repo_slug)).toContain("acme/beta")
    expect(db.listCheckouts({ boxKey: "down" })).toHaveLength(0)

    // Every probed box ran Tier A; the master skips Tier B unless it is named.
    for (const key of ["local", "mac", "builder"]) {
      const scripts = calls.filter((call) => call.boxKey === key)
      expect(scripts.some((call) => call.script.includes("disk_free="))).toBe(true)
      expect(scripts.some((call) => call.script.includes("emit_repo"))).toBe(key !== "local")
    }
    expect(calls.some((call) => call.boxKey === "down")).toBe(false)
  })

  test("isolates a probe failure to its own box", async () => {
    const { broker, db } = makeBroker({ failKeys: new Set(["builder"]) })
    broker.register({
      key: "builder",
      name: "builder",
      transport: "ssh",
      address: "builder.example.ts.net",
    })

    const result = await broker.refresh({ repos: true })
    expect(result.probed).toBe(3)
    expect(result.errors).toBe(1)

    const local = db.getBox("local")!
    const mac = db.getBox("mac")!
    const builder = db.getBox("builder")!
    expect(db.getLatestSample(local.id)).not.toBeNull()
    expect(db.getLatestSample(mac.id)).not.toBeNull()
    expect(db.getLatestSample(builder.id)).toBeNull()
    expect(builder.last_error).toContain("probe failed on builder")
    expect(db.listCheckouts({ boxKey: "mac" }).length).toBeGreaterThan(0)
  })

  test("an empty Tier A probe records last_error instead of a zero sample", async () => {
    const { broker, db } = makeBroker({ emptyKeys: new Set(["builder"]) })
    broker.register({
      key: "builder",
      name: "builder",
      transport: "ssh",
      address: "builder.example.ts.net",
    })

    const result = await broker.refresh({ repos: true })
    expect(result.probed).toBe(3)
    expect(result.errors).toBe(1)

    const builder = db.getBox("builder")!
    expect(builder.last_error).toBe("Empty Tier A probe output")
    expect(db.getLatestSample(builder.id)).toBeNull()

    // The other boxes still produced real samples.
    expect(db.getLatestSample(db.getBox("mac")!.id)).not.toBeNull()
  })

  test("refreshRepos returns the in-flight promise so callers await the real scan", async () => {
    const db = openDb()
    let releaseGate!: () => void
    const gate = new Promise<void>((resolve) => {
      releaseGate = resolve
    })
    let scans = 0
    const transport: BoxTransportRunner = {
      async getServerInfo() {
        return null
      },
      async listPairedMachines() {
        return []
      },
      async runOnBox(box, script) {
        if (script.includes("emit_repo")) {
          scans += 1
          await gate
          return tierBOutput(box.key)
        }
        return tierAOutput(box.key)
      },
    }
    const broker = createBroker({ db, transport, poll: false })
    broker.register({ key: "builder", transport: "ssh", address: "builder.example.ts.net" })

    const first = broker.refreshRepos("builder")
    const second = broker.refreshRepos("builder")
    expect(second).toBe(first)

    releaseGate()
    const [firstResult, secondResult] = await Promise.all([first, second])
    expect(firstResult).toBe(1)
    expect(secondResult).toBe(1)
    expect(scans).toBe(1)
    expect(db.listCheckouts({ boxKey: "builder" })).toHaveLength(1)
  })

  test("a paired box going offline keeps the os, arch, version and custom name it had", async () => {
    const first = makeBroker()
    await first.broker.refresh({ repos: true })
    first.db.updateBoxDiscovery("mac", { name: "Studio" })

    const offline: PairedMachineInfo[] = [
      { id: "mac", status: { type: "offline", os: "Linux", arch: "x64", version: "9.9.9" } },
      { id: "down", status: { type: "offline", os: "Linux", arch: "x64", version: "9.9.9" } },
    ]
    const second = makeTransport({ paired: offline })
    const patched = createBroker({ db: first.db, transport: second.transport, poll: false })
    await patched.refresh({ repos: true })

    const mac = first.db.getBox("mac")!
    expect(mac.name).toBe("Studio")
    expect(mac.os).toBe("Darwin")
    expect(mac.arch).toBe("arm64")
    expect(mac.worker_version).toBe("1.4.2")
  })

  test("flags a box that reports the master's machine_uid", async () => {
    const { broker, db } = makeBroker()
    broker.register({
      key: "clone",
      name: "clone",
      transport: "ssh",
      address: "clone.example.ts.net",
    })
    // The fake reports uid-<key>; make local and clone share one machine id.
    const original = (await broker.refresh({ repos: false })).probed
    expect(original).toBe(3)

    db.updateBoxDiscovery("local", { machine_uid: "uid-shared" })
    db.updateBoxDiscovery("clone", { machine_uid: "uid-shared" })

    // Re-run only the clone; its uid now matches the master's.
    const fake = makeTransport({ uids: { clone: "uid-shared" } })
    const patched = createBroker({ db, transport: fake.transport, poll: false, now: () => 1_700_000_000_000 })
    const result = await patched.refresh({ boxKey: "clone", repos: false })
    expect(result.probed).toBe(1)
    expect(db.getBox("clone")?.last_error).toBe("same machine as master")
  })
})

describe("pick", () => {
  async function readyBroker() {
    const context = makeBroker()
    await context.broker.refresh({ repos: true })
    return context
  }

  test("never selects the master even when it is idle with the exact repo", async () => {
    const { broker, db } = await readyBroker()

    const result = broker.pick({
      title: "fleet work",
      repos: [{ repo: "acme/alpha", commit: "abcdef1234" }],
    })

    expect(result.ok).toBe(true)
    expect(result.selected).not.toBeNull()
    expect(result.selected?.box_key).toBe("mac")
    expect(result.selected?.box_key).not.toBe("local")
    expect(result.task?.box_key).toBe("mac")
    expect(result.task?.title).toBe("fleet work")

    // Both local and mac hold acme/alpha; only the worker is considered.
    expect(result.excluded.some((entry) => entry.box_key === "local")).toBe(true)
    expect(db.listTasks({ boxKey: "local", activeOnly: true })).toHaveLength(0)
    expect(db.listTasks({ boxKey: "mac", activeOnly: true })).toHaveLength(1)
    expect(result.task?.repos[0]?.repo_slug).toBe("acme/alpha")
  })

  test("refuses a second exclusive task on the same box (worker-8 bug)", async () => {
    const { broker, db } = await readyBroker()

    const first = broker.pick({ title: "first" })
    expect(first.ok).toBe(true)
    expect(first.selected?.box_key).toBe("mac")
    expect(first.selected?.active_excl_tasks).toBe(0)

    // The only worker already owns an exclusive task: never stack a second one
    // on it, and never fall back to the master.
    const second = broker.pick({ title: "second" })
    expect(second.ok).toBe(false)
    expect(second.task).toBeNull()
    expect(second.reason).toContain("active exclusive task")
    expect(second.ranked.every((box) => box.box_key !== "local")).toBe(true)
    expect(db.listTasks({ boxKey: "mac", activeOnly: true })).toHaveLength(1)
  })

  test("claim_key is idempotent", async () => {
    const { broker, db } = await readyBroker()

    const first = broker.pick({ title: "retry me", claim_key: "claim-123" })
    const second = broker.pick({ title: "retry me", claim_key: "claim-123" })

    expect(first.ok).toBe(true)
    expect(second.ok).toBe(true)
    expect(second.existing_claim).toBe(true)
    expect(second.selected).toBeNull()
    expect(second.reason).toBe("existing claim for claim_key")
    expect(second.task?.id).toBe(first.task?.id)
    expect(db.listTasks({ activeOnly: true })).toHaveLength(1)
  })

  test("a claim_key from a finished task never answers a pinned pick", async () => {
    const { broker, db } = await readyBroker()
    broker.register({ key: "builder", name: "builder", transport: "ssh", address: "builder.example.ts.net" })
    await broker.refresh({ repos: true })

    const first = broker.pick({ title: "old", claim_key: "ck-1", box: "mac" })
    expect(first.ok).toBe(true)
    expect(first.task?.box_key).toBe("mac")
    db.releaseTask(first.task!.id, { status: "done" })

    const result = broker.pick({ title: "retry", claim_key: "ck-1", box: "builder" })
    expect(result.ok).toBe(true)
    expect(result.existing_claim).toBe(false)
    expect(result.task?.box_key).toBe("builder")
    expect(result.task?.status).toBe("claimed")
    expect(result.task?.id).not.toBe(first.task?.id)
    // The finished row stays finished; only its key moved.
    expect(db.getTask(first.task!.id)?.claim_key).toBeNull()
  })

  test("a live claim_key only answers its own box; another pinned box is a new claim", async () => {
    const { broker, db } = await readyBroker()
    broker.register({ key: "builder", name: "builder", transport: "ssh", address: "builder.example.ts.net" })
    await broker.refresh({ repos: true })

    const first = broker.pick({ title: "live", claim_key: "ck-2", box: "mac" })
    expect(first.ok).toBe(true)
    expect(first.task?.box_key).toBe("mac")

    // Unpinned and same-box retries are idempotent.
    for (const retry of [
      broker.pick({ title: "retry", claim_key: "ck-2" }),
      broker.pick({ title: "retry", claim_key: "ck-2", box: "mac" }),
    ]) {
      expect(retry.existing_claim).toBe(true)
      expect(retry.task?.id).toBe(first.task?.id)
    }

    // An ineligible pinned box creates nothing and leaves mac's key intact.
    const ineligible = broker.pick({ title: "nope", claim_key: "ck-2", box: "down" })
    expect(ineligible.ok).toBe(false)
    expect(db.getTaskByClaimKey("ck-2")?.id).toBe(first.task?.id)

    // Pinning another live worker claims it afresh...
    const elsewhere = broker.pick({ title: "elsewhere", claim_key: "ck-2", box: "builder" })
    expect(elsewhere.ok).toBe(true)
    expect(elsewhere.existing_claim).toBe(false)
    expect(elsewhere.task?.box_key).toBe("builder")
    expect(elsewhere.task?.status).toBe("claimed")
    expect(elsewhere.task?.id).not.toBe(first.task?.id)

    // ...while mac's live claim keeps running, minus the reused key.
    const macTask = db.getTask(first.task!.id)
    expect(macTask?.status).toBe("claimed")
    expect(macTask?.claim_key).toBeNull()
    expect(db.getTaskByClaimKey("ck-2")?.id).toBe(elsewhere.task?.id)
  })

  test("dry_run ranks a worker but creates no task", async () => {
    const { broker, db } = await readyBroker()

    const result = broker.pick({ title: "preview", dry_run: true })

    expect(result.ok).toBe(true)
    expect(result.selected?.box_key).toBe("mac")
    expect(result.task).toBeNull()
    expect(result.reason).toBe(result.selected?.summary)
    expect(db.listTasks({ activeOnly: true })).toHaveLength(0)
  })

  test("a busy worker refuses exclusive work but still accepts readonly work", async () => {
    const { broker } = await readyBroker()

    const first = broker.pick({ title: "fills the only slot" })
    expect(first.ok).toBe(true)
    expect(first.selected?.admissible).toBe(true)

    const second = broker.pick({ title: "fleet is busy" })
    expect(second.ok).toBe(false)
    expect(second.reason).toContain("active exclusive task")
    expect(second.ranked.every((box) => box.box_key !== "local")).toBe(true)

    // Readonly work coexists with the exclusive task, still never on the master.
    const readonly = broker.pick({ title: "read along", mode: "readonly" })
    expect(readonly.ok).toBe(true)
    expect(readonly.selected?.box_key).toBe("mac")
    expect(readonly.selected?.active_excl_tasks).toBe(1)
  })

  test("a conflicted checkout gets a locked managed worktree path", async () => {
    const { broker, db } = await readyBroker()

    const first = broker.pick({ title: "hold the checkout", repos: [{ repo: "acme/alpha", commit: "abcdef1234" }] })
    expect(first.ok).toBe(true)
    expect(first.selected?.box_key).toBe("mac")
    expect(first.task?.repos[0]?.checkout_path).toBe("/home/me/projects/alpha")

    // Readonly coexists with the exclusive task, so it can take a sibling worktree.
    const second = broker.pick({
      title: "sibling worktree",
      mode: "readonly",
      repos: [{ repo: "acme/alpha", commit: "abcdef1234" }],
    })
    expect(second.ok).toBe(true)
    expect(second.selected?.box_key).toBe("mac")

    const match = second.selected?.repo_matches[0]
    expect(match?.needs_worktree).toBe(true)
    expect(match?.checkout_path).not.toBeNull()
    // Tier A reported no home, so the home prefix is derived from the canonical
    // checkout path rather than left as a literal "~/projects".
    expect(match?.checkout_path).toMatch(/^\/home\/me\/projects\/zz_worktrees\/acme__alpha--tsk_[a-f0-9]{16}$/)
    expect(match?.checkout_path).toBe(second.task?.repos[0]?.checkout_path)

    const mac = db.getBox("mac")!
    expect(db.getActiveLockedPaths(mac.id).has(match!.checkout_path!)).toBe(true)
  })

  test("home_dir from Tier A expands ~/projects to a canonical managed worktree path", async () => {
    const { broker, db } = await readyBroker()
    db.updateBoxDiscovery("mac", { home_dir: "/Users/me" })

    const first = broker.pick({ title: "hold the checkout", repos: [{ repo: "acme/alpha", commit: "abcdef1234" }] })
    expect(first.ok).toBe(true)

    const second = broker.pick({
      title: "sibling worktree",
      mode: "readonly",
      repos: [{ repo: "acme/alpha", commit: "abcdef1234" }],
    })
    expect(second.ok).toBe(true)
    expect(second.selected?.box_key).toBe("mac")

    const match = second.selected?.repo_matches[0]
    expect(match?.needs_worktree).toBe(true)
    expect(match?.checkout_path).toMatch(/^\/Users\/me\/projects\/zz_worktrees\/acme__alpha--tsk_[a-f0-9]{16}$/)
    expect(match?.checkout_path).toBe(second.task?.repos[0]?.checkout_path)
    expect(second.task?.repos[0]?.checkout_path).not.toContain("~")
  })
})

describe("pick committed box", () => {
  async function readyBroker() {
    const context = makeBroker()
    await context.broker.refresh({ repos: true })
    return context
  }

  test("concurrent exclusive picks never double-assign and always name their committed row", async () => {
    const dir = mkdtempSync(path.join(tmpdir(), "poller-committed-"))
    const dbPath = path.join(dir, "fleet.db")
    const db = FleetDb.open(dbPath)
    openDbs.push(db)
    // A second connection on the same WAL file reads what SQLite really committed.
    const inspector = FleetDb.open(dbPath)
    openDbs.push(inspector)
    const fake = makeTransport()
    const broker = createBroker({ db, transport: fake.transport, poll: false })
    broker.register({ key: "builder", name: "builder", transport: "ssh", address: "builder.example.ts.net" })
    for (let i = 1; i <= 3; i++) {
      broker.register({
        key: "worker-" + i,
        name: "worker-" + i,
        transport: "ssh",
        address: "worker-" + i + ".example.ts.net",
      })
    }
    await broker.refresh({ repos: true })

    try {
      const picks = await Promise.all(
        Array.from({ length: 8 }, (_, i) =>
          (async () =>
            broker.pick({
              title: "concurrent-" + i,
              mode: "exclusive",
              ...(i % 2 === 0 ? { claim_key: "ck-concurrent-" + i } : {}),
            }))(),
        ),
      )

      const granted = picks.filter((res) => res.ok)
      expect(granted.length).toBeGreaterThan(1)
      const boxes = new Set<string>()
      for (const res of granted) {
        expect(res.task).not.toBeNull()
        const task = res.task!
        expect(res.box).toBe(task.box_key)
        expect(res.selected).not.toBeNull()
        expect(res.selected?.box_key).toBe(task.box_key)
        expect(res.selected?.box_id).toBe(task.box_id)
        const live = inspector.getTask(task.id)
        expect(live).not.toBeNull()
        expect(live?.box_id).toBe(task.box_id)
        expect(live?.box_key).toBe(task.box_key)
        boxes.add(task.box_key)
      }
      // Every granted exclusive claim holds a distinct box: zero double-assignment.
      expect(boxes.size).toBe(granted.length)
    } finally {
      broker.stop()
      rmSync(dir, { recursive: true, force: true })
    }
  })

  test("an existing live claim on another box is never reported as the winner's box", async () => {
    const { broker, db } = await readyBroker()
    broker.register({ key: "builder", name: "builder", transport: "ssh", address: "builder.example.ts.net" })
    await broker.refresh({ repos: true })

    const builder = db.getBox("builder")!
    const live = db.claimTask({
      boxId: builder.id,
      title: "already live",
      claimKey: "ck-cross",
      mode: "exclusive",
      nowMs: Date.now(),
    })

    // Reproduce `claim.existing` answering with a live task on another box
    // than the fresh ranking's winner.
    const original = db.claimTask.bind(db)
    const patched = ((input: { claimKey?: string | null }) => {
      if (input.claimKey === "ck-cross") return { task: db.getTask(live.task.id)!, existing: true }
      return original(input as Parameters<typeof db.claimTask>[0])
    }) as typeof db.claimTask
    ;(db as unknown as { claimTask: typeof db.claimTask }).claimTask = patched
    try {
      // Pin mac so the early idempotent return cannot answer; claimTask then
      // returns builder's live claim instead of a fresh mac row.
      const res = broker.pick({ title: "cross", claim_key: "ck-cross", box: "mac", mode: "exclusive" })

      expect(res.ok).toBe(true)
      expect(res.existing_claim).toBe(true)
      expect(res.task?.box_key).toBe("builder")
      expect(res.box).toBe("builder")
      expect(res.box).toBe(res.task?.box_key)
      // `selected` must never describe the pre-commit winner (mac).
      expect(res.selected === null || res.selected.box_key === res.task?.box_key).toBe(true)
      expect(res.selected?.box_key).not.toBe("mac")
    } finally {
      ;(db as unknown as { claimTask: typeof db.claimTask }).claimTask = original
    }
  })

  test("a claim_key retry reports the committed box and no selected box", async () => {
    const { broker } = await readyBroker()

    const first = broker.pick({ title: "retry me", claim_key: "ck-retry" })
    expect(first.ok).toBe(true)

    const retry = broker.pick({ title: "retry me", claim_key: "ck-retry" })
    expect(retry.ok).toBe(true)
    expect(retry.existing_claim).toBe(true)
    expect(retry.selected).toBeNull()
    expect(retry.box).toBe(retry.task?.box_key)
    expect(retry.box).toBe(first.box)
  })
})

describe("clean", () => {
  async function readyBroker() {
    const context = makeBroker()
    await context.broker.refresh({ repos: true })
    return context
  }

  test("dry_run defaults on and never removes master or darwin boxes", async () => {
    const { broker, db } = await readyBroker()

    const result = await broker.clean({ dry_run: true })
    expect(result.dry_run).toBe(true)
    expect(result.total_removed).toBe(0)

    const master = result.boxes.find((box) => box.box_key === "local")
    expect(master?.skipped_box).toBe("master box")
    expect(master?.removed).toBe(0)
    expect(master?.items).toEqual([])

    const darwin = result.boxes.find((box) => box.box_key === "mac")
    expect(darwin?.skipped_box?.toLowerCase()).toContain("gc disabled")
    expect(darwin?.skipped_box?.toLowerCase()).toContain("darwin")
    expect(darwin?.removed).toBe(0)

    // The preview must not drop any checkout inventory.
    expect(db.listCheckouts({ boxKey: "mac" }).length).toBeGreaterThan(0)

    const defaulted = await broker.clean()
    expect(defaulted.dry_run).toBe(true)

    const namedMaster = await broker.clean({ box: "local", dry_run: true })
    expect(namedMaster.boxes[0]?.skipped_box).toBe("master box")
  })

  test("a non-dry clean sweeps an idle Linux worker for stray task scopes", async () => {
    const { broker, calls } = makeBroker({
      paired: [
        {
          id: "worker-1",
          status: { type: "online", os: "Linux", arch: "x64", version: "1.4.2" },
        },
      ],
    })
    await broker.refresh({ repos: true })

    await broker.clean({ box: "worker-1", dry_run: false })

    expect(calls.some((call) => call.boxKey === "worker-1" && call.script.includes("SWEEP=ok"))).toBe(true)
  })
})

describe("shell lifecycle", () => {
  interface EventOptions {
    parents?: Record<string, string | null>
    shells?: Map<string, ShellStatusInfo>
    outputs?: Map<string, number>
    alive?: "ALIVE=0" | "ALIVE=1"
    busy?: "BUSY=0" | "BUSY=1"
    cpuQuiet?: boolean
    killFailures?: number
    /** Delays a lineage lookup so tests can land an exit before it resolves. */
    parentGate?: Promise<void>
  }

  function fakeClock(start = 2_000_000) {
    let ms = start
    return {
      now: () => ms,
      sleep: async (advance: number) => {
        ms += advance
      },
      advance: (advance: number) => {
        ms += advance
      },
    }
  }

  function eventBroker(options: EventOptions = {}) {
    const clock = fakeClock()
    const base = makeTransport()
    const shells = options.shells ?? new Map<string, ShellStatusInfo>()
    const outputs = options.outputs ?? new Map<string, number>()
    const parents = options.parents ?? {}
    const killState = { attempts: 0 }

    const transport: BoxTransportRunner = {
      ...base.transport,
      async getSessionParent(sessionId: string) {
        if (options.parentGate) await options.parentGate
        return parents[sessionId] ?? null
      },
      async getShell(shellId: string) {
        // A shell the test started through an event is presumed running until
        // the test marks it exited; shells a test explicitly registers win.
        return shells.get(shellId) ?? { status: "running", exitCode: null }
      },
      async readShellOutput(shellId: string) {
        const size = outputs.get(shellId) ?? 0
        return { output: "", cursor: size, size }
      },
      async runOnBox(box, script, opts) {
        if (script.includes("CLEANED=")) {
          killState.attempts += 1
          if (killState.attempts <= (options.killFailures ?? 0)) throw new Error("kill failed")
          return "CLEANED=1\n"
        }
        if (script.includes("ALIVE=")) return (options.alive ?? "ALIVE=0") + "\n"
        if (script.includes("BUSY=")) return (options.busy ?? "BUSY=0") + "\n"
        const output = await base.transport.runOnBox(box, script, opts)
        return options.cpuQuiet ? output.replace("cpu_percent=12.5", "cpu_percent=1") : output
      },
    }

    const db = openDb()
    const broker = createBroker({ db, transport, poll: false, now: clock.now, sleep: clock.sleep })
    return { broker, db, transport, clock, shells, outputs, base, killAttempts: () => killState.attempts }
  }

  async function readyTask(options: EventOptions = {}, pick: Record<string, unknown> = {}) {
    const context = eventBroker(options)
    await context.broker.refresh({ repos: true })
    const picked = context.broker.pick({ title: "shell task", caller_session: "ses_owner", ...pick })
    expect(picked.ok).toBe(true)
    expect(picked.task?.box_key).toBe("mac")
    return { ...context, taskId: picked.task!.id }
  }

  test("created from the owner session attaches the shell and refreshes the lease", async () => {
    const { broker, db, taskId, clock } = await readyTask()
    const pickedAt = clock.now()

    broker.handleShellEvent("created", {
      id: "sh_setup",
      sessionID: "ses_owner",
      file: "mac:/home/me/.cache/opencode/shell/sh_setup.out",
    })
    await Bun.sleep(10)

    const task = db.getTask(taskId)
    expect(task?.shell_id).toBeNull()
    expect(task?.status).toBe("running")
    expect(task?.has_run_shell).toBe(1)
    expect(task?.heartbeat_at_ms).toBe(pickedAt)
    expect(task?.lease_expires_at_ms).toBe(pickedAt + 900_000)

    // A tracked shell holds the lease even past the old lease expiry.
    clock.advance(10 * 60 * 1000)
    const reaped = await broker.reapTasks()
    expect(reaped.released).toBe(0)
    expect(reaped.expired).toBe(0)
    expect(db.getTask(taskId)?.status).toBe("running")
  })

  test("exited starts a 15-minute grace, then releases done", async () => {
    const { broker, db, taskId, clock } = await readyTask()

    broker.handleShellEvent("created", { id: "sh_1", sessionID: "ses_owner", cwd: "mac:~/projects" })
    clock.advance(5_000)
    broker.handleShellEvent("exited", { id: "sh_1", exitCode: 0, status: "exited" })
    const exitAt = clock.now()

    let task = db.getTask(taskId)!
    expect(task.status).toBe("running")
    expect(task.has_run_shell).toBe(1)
    expect(task.last_exit_code).toBe(0)
    expect(task.ended_at_ms).toBeNull()
    expect(task.lease_expires_at_ms).toBe(exitAt + 900_000)

    // Inside the grace window the box stays leased.
    clock.advance(899_000)
    await broker.refresh({ repos: false })
    let reaped = await broker.reapTasks()
    expect(reaped.released).toBe(0)
    expect(reaped.expired).toBe(0)
    expect(db.getTask(taskId)?.status).toBe("running")

    // Past it, with nothing alive on the box, the lease is released cleanly.
    clock.advance(2_000)
    await broker.refresh({ repos: false })
    reaped = await broker.reapTasks()
    expect(reaped.released).toBe(1)
    expect(reaped.expired).toBe(0)
    task = db.getTask(taskId)!
    expect(task.status).toBe("done")
    expect(task.error).toBeNull()
    expect(task.ended_at_ms).toBe(clock.now())
    expect(db.listTasks({ boxKey: "mac", activeOnly: true })).toHaveLength(0)
    await Bun.sleep(20)
  })

  test("exited with a non-zero code releases failed after the grace", async () => {
    const { broker, db, taskId, clock } = await readyTask()

    broker.handleShellEvent("created", { id: "sh_fail", sessionID: "ses_owner", cwd: "mac:~/projects" })
    broker.handleShellEvent("exited", { id: "sh_fail", exitCode: 2 })

    expect(db.getTask(taskId)?.status).toBe("running")
    expect(db.getTask(taskId)?.last_exit_code).toBe(2)

    clock.advance(901_000)
    await broker.refresh({ repos: false })
    const reaped = await broker.reapTasks()
    expect(reaped.released).toBe(1)
    const task = db.getTask(taskId)!
    expect(task.status).toBe("failed")
    expect(task.error).toBe("exit 2")
    await Bun.sleep(20)
  })

  test("multi-command manual pick stays alive across commands and the grace between them", async () => {
    const { broker, db, taskId, clock } = await readyTask({}, { grace_sec: 180 })

    // Command 1.
    broker.handleShellEvent("created", { id: "sh_1", sessionID: "ses_owner", cwd: "mac:~/projects" })
    clock.advance(10_000)
    await broker.refresh({ repos: false })
    expect((await broker.reapTasks()).released).toBe(0)
    expect(db.getTask(taskId)?.status).toBe("running")

    broker.handleShellEvent("exited", { id: "sh_1", exitCode: 0 })
    const command1ExitAt = clock.now()

    // Between commands, still inside the grace window.
    clock.advance(60_000)
    await broker.refresh({ repos: false })
    expect((await broker.reapTasks()).released).toBe(0)
    expect(db.getTask(taskId)?.status).toBe("running")
    expect(db.getTask(taskId)?.lease_expires_at_ms).toBe(command1ExitAt + 180_000)

    // Command 2 starts and resets the window.
    broker.handleShellEvent("created", { id: "sh_2", sessionID: "ses_owner", cwd: "mac:~/projects" })
    clock.advance(5_000)
    await broker.refresh({ repos: false })
    expect((await broker.reapTasks()).released).toBe(0)

    broker.handleShellEvent("exited", { id: "sh_2", exitCode: 0 })
    const command2ExitAt = clock.now()
    clock.advance(179_000)
    await broker.refresh({ repos: false })
    expect((await broker.reapTasks()).released).toBe(0)
    expect(db.getTask(taskId)?.status).toBe("running")

    clock.advance(2_000)
    await broker.refresh({ repos: false })
    const reaped = await broker.reapTasks()
    expect(reaped.released).toBe(1)
    const task = db.getTask(taskId)!
    expect(task.status).toBe("done")
    expect(task.last_exit_code).toBe(0)
    expect(task.lease_expires_at_ms).toBe(command2ExitAt + 180_000)
    await Bun.sleep(20)
  })

  test("a subagent child session holds the parent lease and resets the grace", async () => {
    const { broker, db, taskId, clock } = await readyTask({
      parents: { ses_child: "ses_owner", ses_grand: "ses_child" },
    })

    broker.handleShellEvent("created", {
      id: "sh_child",
      sessionID: "ses_child",
      file: "mac:/home/me/.cache/opencode/shell/sh_child.out",
    })
    await Bun.sleep(10)

    expect(db.getTask(taskId)?.has_run_shell).toBe(1)
    expect(db.getTask(taskId)?.status).toBe("running")

    clock.advance(60_000)
    await broker.refresh({ repos: false })
    expect((await broker.reapTasks()).released).toBe(0)
    expect(db.getTask(taskId)?.status).toBe("running")

    broker.handleShellEvent("exited", { id: "sh_child", exitCode: 0 })
    const childExitAt = clock.now()

    // A grandchild starting well inside the grace resets it.
    clock.advance(170_000)
    await broker.refresh({ repos: false })
    expect((await broker.reapTasks()).released).toBe(0)
    broker.handleShellEvent("created", { id: "sh_grand", sessionID: "ses_grand", cwd: "mac:~/projects" })
    await Bun.sleep(10)
    const grandStartAt = clock.now()
    expect(db.getTask(taskId)?.heartbeat_at_ms).toBe(grandStartAt)
    expect(db.getTask(taskId)?.lease_expires_at_ms).toBe(grandStartAt + 900_000)

    // 100s after the grandchild started is > 180s after the child exit, yet
    // the running grandchild still holds the lease.
    clock.advance(100_000)
    await broker.refresh({ repos: false })
    expect((await broker.reapTasks()).released).toBe(0)
    expect(db.getTask(taskId)?.status).toBe("running")

    broker.handleShellEvent("exited", { id: "sh_grand", exitCode: 0 })
    expect(db.getTask(taskId)?.lease_expires_at_ms).toBe(clock.now() + 900_000)
    expect(db.getTask(taskId)?.lease_expires_at_ms).toBeGreaterThan(childExitAt + 180_000)
  })

  test("a grandchild session deeper than one level is still owned by the parent", async () => {
    const { broker, db, taskId } = await readyTask({
      parents: { ses_child: "ses_owner", ses_grand: "ses_child" },
    })

    broker.handleShellEvent("created", { id: "sh_grand", sessionID: "ses_grand", cwd: "mac:~/projects" })
    await Bun.sleep(10)

    expect(db.getTask(taskId)?.has_run_shell).toBe(1)
    expect(db.getTask(taskId)?.status).toBe("running")
  })

  test("a shell that exits while its lineage lookup is in flight is still recorded", async () => {
    let openGate!: () => void
    const parentGate = new Promise<void>((resolve) => {
      openGate = resolve
    })
    const { broker, db, taskId, clock } = await readyTask({
      parents: { ses_child: "ses_owner" },
      parentGate,
    })

    broker.handleShellEvent("created", { id: "sh_race", sessionID: "ses_child", cwd: "mac:~/projects" })
    clock.advance(1_000)
    broker.handleShellEvent("exited", { id: "sh_race", exitCode: 0 })

    // The task is not attached yet: the exit is remembered instead.
    expect(db.getTask(taskId)?.has_run_shell).toBe(0)

    openGate()
    await Bun.sleep(20)

    const task = db.getTask(taskId)!
    expect(task.has_run_shell).toBe(1)
    expect(task.status).toBe("running")
    expect(task.last_exit_code).toBe(0)
    expect(task.lease_expires_at_ms).toBe(clock.now() + 900_000)
    // Already exited: it must not stay tracked and hold the lease forever.
    expect((await broker.reapTasks()).released).toBe(0)
  })

  test("an unrelated session's shell does not attach to the lease", async () => {
    const { broker, db, taskId, clock } = await readyTask({ parents: { ses_other: "ses_someone_else" } })

    broker.handleShellEvent("created", { id: "sh_other", sessionID: "ses_other", cwd: "mac:~/projects" })
    await Bun.sleep(10)

    expect(db.getTask(taskId)?.has_run_shell).toBe(0)
    expect(db.getTask(taskId)?.heartbeat_at_ms).toBe(clock.now())
  })

  test("a late release and shell exit leave an expired lease and its replacement alone", async () => {
    const { broker, db, clock, taskId, killAttempts } = await readyTask({}, { grace_sec: 5 })
    clock.advance(10_000)
    await broker.refresh({ repos: false })
    await broker.reapTasks()
    const expired = db.getTask(taskId)!
    expect(expired.status).toBe("expired")

    const replacement = broker.pick({ title: "replacement" })
    expect(replacement.ok).toBe(true)
    const attempts = killAttempts()
    clock.advance(5_000)
    broker.release(taskId, { status: "failed", error: "late retry" })
    expect(db.getTask(taskId)).toEqual(expired)
    db.recordShellExit(taskId, 1, expired.ended_at_ms! + 6_000)
    expect(db.getTask(taskId)).toEqual(expired)
    expect(db.getBox("mac")?.needs_clean).toBe(0)
    expect(killAttempts()).toBe(attempts)
    expect(db.getTask(replacement.task!.id)?.status).toBe("claimed")
  })

  test("an idle pick expires after grace_sec, marks needs_clean, cleans and clears it", async () => {
    const { broker, db, taskId, clock, killAttempts } = await readyTask(
      { killFailures: 2 },
      { grace_sec: 5 },
    )

    clock.advance(10_000)
    await broker.refresh({ repos: false })

    const first = await broker.reapTasks()
    expect(first.expired).toBe(1)
    expect(first.released).toBe(0)
    expect(first.cleaned).toBe(0)
    expect(db.getTask(taskId)?.status).toBe("expired")
    expect(db.getTask(taskId)?.error).toBe("idle past grace with no active work")
    expect(db.getBox("mac")?.needs_clean).toBe(1)

    const refused = broker.pick({ title: "reuse" })
    expect(refused.ok).toBe(false)
    expect(refused.reason).toContain("needs cleanup")

    const second = await broker.reapTasks()
    expect(second.cleaned).toBe(1)
    expect(db.getBox("mac")?.needs_clean).toBe(0)
    expect(killAttempts()).toBe(3)

    const reuse = broker.pick({ title: "reuse" })
    expect(reuse.ok).toBe(true)
    expect(reuse.selected?.box_key).toBe("mac")
  })

  test("legacy leases ignore a far-future expiry and release once nothing is alive", async () => {
    const { broker, db, taskId, clock } = await readyTask()

    // A pre-upgrade lease: no grace window stored and a far-future expiry.
    const raw = (db as unknown as { db: { prepare: (sql: string) => { run: (...args: unknown[]) => unknown } } }).db
    raw
      .prepare("UPDATE _fleet_task SET grace_sec = NULL, lease_expires_at_ms = ? WHERE id = ?")
      .run(clock.now() + 1_000_000_000_000, taskId)
    expect(db.getTask(taskId)?.grace_sec).toBeNull()

    clock.advance(901_000)
    await broker.refresh({ repos: false })
    const reaped = await broker.reapTasks()

    expect(reaped.expired).toBe(1)
    expect(db.getTask(taskId)?.status).toBe("expired")
    expect(db.listTasks({ boxKey: "mac", activeOnly: true })).toHaveLength(0)
  })

  test("a legacy lease stays held while the worker still has a live child (BUSY=1)", async () => {
    const { broker, db, taskId, clock } = await readyTask({ busy: "BUSY=1" })

    const raw = (db as unknown as { db: { prepare: (sql: string) => { run: (...args: unknown[]) => unknown } } }).db
    raw
      .prepare("UPDATE _fleet_task SET grace_sec = NULL, lease_expires_at_ms = ? WHERE id = ?")
      .run(clock.now() + 1_000_000_000_000, taskId)

    clock.advance(181_000)
    await broker.refresh({ repos: false })
    const reaped = await broker.reapTasks()

    expect(reaped.expired).toBe(0)
    expect(reaped.released).toBe(0)
    const task = db.getTask(taskId)!
    expect(task.status === "claimed" || task.status === "running").toBe(true)
    expect(task.lease_expires_at_ms).toBeGreaterThan(clock.now())
  })

  test("a bound shell that is alive but silent stays held and is flagged hung", async () => {
    const context = await readyTask({
      cpuQuiet: true,
      alive: "ALIVE=1",
      shells: new Map([["sh_bound", { status: "running", exitCode: null }]]),
    })
    const { broker, db, taskId, clock } = context

    db.bindShell(taskId, "sh_bound", clock.now())
    db.updateTaskProgress(taskId, 5, clock.now())

    clock.advance(16 * 60 * 1000)
    const reaped = await broker.reapTasks()

    expect(reaped.released).toBe(0)
    expect(reaped.expired).toBe(0)
    expect(reaped.hung).toBe(1)
    const task = db.getTask(taskId)!
    expect(task.status).toBe("running")
    expect(task.shell_id).toBe("sh_bound")
    expect(task.hung_since_ms).not.toBeNull()
    expect(task.hung_reason).toContain("no output")
    // The lease is kept, never handed to another task.
    expect(task.lease_expires_at_ms).toBeGreaterThan(clock.now())
  })

  test("a tracked shell that is alive but silent stays held and is flagged hung", async () => {
    const { broker, db, taskId, clock } = await readyTask({ cpuQuiet: true, alive: "ALIVE=1" })

    broker.handleShellEvent("created", { id: "sh_tracked", sessionID: "ses_owner", cwd: "mac:~/projects" })
    db.updateTaskProgress(taskId, 0, clock.now())

    clock.advance(16 * 60 * 1000)
    const reaped = await broker.reapTasks()

    expect(reaped.released).toBe(0)
    expect(reaped.expired).toBe(0)
    expect(reaped.hung).toBe(1)
    const task = db.getTask(taskId)!
    expect(task.status).toBe("running")
    expect(task.shell_id).toBeNull()
    expect(task.hung_since_ms).not.toBeNull()
    expect(task.lease_expires_at_ms).toBeGreaterThan(clock.now())
  })

  async function readyLinuxTask(options: EventOptions = {}, pick: Record<string, unknown> = {}) {
    const context = eventBroker(options)
    context.broker.register({
      key: "lin-1",
      name: "lin-1",
      transport: "ssh",
      address: "lin-1.example.ts.net",
      role: "worker",
      scan_roots: ["~/projects"],
    })
    await context.broker.refresh({ repos: false })
    const picked = context.broker.pick({ title: "linux task", caller_session: "ses_owner", box: "lin-1", ...pick })
    expect(picked.ok).toBe(true)
    expect(picked.task?.box_key).toBe("lin-1")
    return { ...context, taskId: picked.task!.id }
  }

  test("a phantom bound shell (ALIVE=0) on an online Linux box is expired after the phantom grace", async () => {
    const { broker, db, taskId, clock } = await readyLinuxTask({ alive: "ALIVE=0" })
    db.bindShell(taskId, "sh_ghost", clock.now())
    db.updateTaskProgress(taskId, 5, clock.now())

    // 61 s of silence: past PHANTOM_SHELL_GRACE_MS, well short of HUNG_AFTER_MS.
    clock.advance(61_000)
    await broker.refresh({ repos: false })
    const reaped = await broker.reapTasks()

    expect(reaped.phantom).toBe(1)
    expect(reaped.expired).toBe(1)
    expect(reaped.hung).toBe(0)
    const task = db.getTask(taskId)!
    expect(task.status).toBe("expired")
    expect(task.error).toContain("phantom")
  })

  test("a phantom tracked shell is evicted but its manual grace still ends the claim next pass", async () => {
    const { broker, db, taskId, clock } = await readyLinuxTask({ alive: "ALIVE=0" })
    broker.handleShellEvent("created", { id: "sh_ghost", sessionID: "ses_owner", cwd: "lin-1:~/projects" })
    await Bun.sleep(10)

    clock.advance(16 * 60 * 1000)
    await broker.refresh({ repos: false })
    const first = await broker.reapTasks()

    expect(first.phantom).toBe(1)
    expect(first.hung).toBe(0)
    let task = db.getTask(taskId)!
    // The dead shell is evicted, but the manual claim keeps its grace.
    expect(task.status).toBe("running")
    expect(task.last_exit_code).toBe(1)

    // Recording the dead shell's exit restarted the between-commands grace.
    const second = await broker.reapTasks()
    expect(second.released).toBe(0)

    clock.advance(15 * 60 * 1000 + 1_000)
    await broker.refresh({ repos: false })
    const third = await broker.reapTasks()
    expect(third.released).toBe(1)
    task = db.getTask(taskId)!
    expect(task.status).toBe("failed")
  })

  test("a tracked shell that exited unnoticed is cross-checked and starts the grace", async () => {
    const shells = new Map<string, ShellStatusInfo>()
    const { broker, db, taskId, clock } = await readyTask({ shells })

    broker.handleShellEvent("created", { id: "sh_missed", sessionID: "ses_owner", cwd: "mac:~/projects" })
    // The exit event never arrives; the reaper's getShell sees it.
    shells.set("sh_missed", { status: "exited", exitCode: 0 })

    clock.advance(10_000)
    await broker.refresh({ repos: false })
    const reaped = await broker.reapTasks()

    expect(reaped.released).toBe(0)
    expect(reaped.expired).toBe(0)
    const task = db.getTask(taskId)!
    expect(task.status).toBe("running")
    expect(task.last_exit_code).toBe(0)
    expect(task.lease_expires_at_ms).toBe(clock.now() + 900_000)
  })

  test("release returns a running shell to unattached, and the same session's next pick adopts it", async () => {
    const { broker, db, taskId, clock } = await readyTask()

    broker.handleShellEvent("created", { id: "sh_orphan", sessionID: "ses_owner", cwd: "mac:~/projects" })
    expect(db.getTask(taskId)?.has_run_shell).toBe(1)

    broker.release(taskId)
    expect(db.getTask(taskId)?.status).toBe("done")
    // Rule 6: the box is flagged synchronously, before any cleanup runs.
    expect(db.getBox("mac")?.needs_clean).toBe(1)
    await broker.cleanupTask?.("mac", taskId)
    expect(db.getBox("mac")?.needs_clean).toBe(0)

    // The shell itself never saw the release: it is still live on the box.
    const second = broker.pick({ title: "second", caller_session: "ses_owner" })
    expect(second.ok).toBe(true)
    expect(second.task?.box_key).toBe("mac")
    const secondId = second.task!.id
    expect(secondId).not.toBe(taskId)

    // Past the idle grace the reaper finds the orphan and adopts it as live
    // work for the new lease instead of expiring it.
    clock.advance(16 * 60 * 1000)
    await broker.refresh({ repos: false })
    const reaped = await broker.reapTasks()
    expect(reaped.expired).toBe(0)
    expect(reaped.released).toBe(0)

    const adopted = db.getTask(secondId)!
    expect(adopted.has_run_shell).toBe(1)
    expect(adopted.status === "claimed" || adopted.status === "running").toBe(true)
    expect(adopted.lease_expires_at_ms).toBeGreaterThan(clock.now())
  })
})

describe("run", () => {
  function fakeClock(start = 2_000_000) {
    let ms = start
    return {
      now: () => ms,
      sleep: async (advance: number) => {
        ms += advance
      },
      advance: (advance: number) => {
        ms += advance
      },
    }
  }

  function shellBroker(options: {
    startShellError?: string
    exitCode?: number
    finishAfterPolls?: number
    output?: string
    paired?: PairedMachineInfo[]
  } = {}) {
    const clock = fakeClock()
    const calls: Array<{ boxKey: string; script: string }> = []
    const started: Array<{ boxKey: string; command: string; workdir: string }> = []
    let polls = 0
    const output = options.output ?? "hello from the box\n"
    const transport: BoxTransportRunner = {
      async getServerInfo() {
        return { hostname: "fleet-host" }
      },
      async listPairedMachines() {
        return options.paired ?? defaultPairedMachines()
      },
      async runOnBox(box, script) {
        calls.push({ boxKey: box.key, script })
        if (script.includes("emit_repo")) return tierBOutput(box.key)
        if (script.includes("ALIVE=")) return "ALIVE=0\n"
        return tierAOutput(box.key)
      },
      async startShell(boxKey, command, workdir) {
        if (options.startShellError) throw new Error(options.startShellError)
        started.push({ boxKey, command, workdir })
        return { id: "sh_test", status: "running" }
      },
      async getShell() {
        polls += 1
        if (polls >= (options.finishAfterPolls ?? Number.POSITIVE_INFINITY)) {
          return { status: "exited", exitCode: options.exitCode ?? 0 }
        }
        return { status: "running", exitCode: null }
      },
      async readShellOutput(_shellId, opts = {}) {
        const cursor = opts.cursor ?? 0
        return { output: output.slice(cursor), cursor: output.length, size: output.length }
      },
    }
    const db = openDb()
    const broker = createBroker({ db, transport, poll: false, now: clock.now, sleep: clock.sleep })
    return { broker, db, transport, clock, calls, started }
  }

  async function ready(options: Parameters<typeof shellBroker>[0] = {}) {
    const context = shellBroker(options)
    await context.broker.refresh({ repos: true })
    return context
  }

  test("picks a worker, tags the shell, waits and releases done on exit 0", async () => {
    const { broker, db, started, calls } = await ready({ exitCode: 0, finishAfterPolls: 1 })

    const result = await broker.run({ command: "echo hi", wait_ms: 1_000 })

    expect(result.ok).toBe(true)
    expect(result.box).toBe("mac")
    expect(result.box).not.toBe("local")
    expect(result.task_id).not.toBeNull()
    expect(result.workdir).toBe("~")

    // The command runs on the worker, tagged so the reaper can find its tree.
    expect(started).toHaveLength(1)
    expect(started[0].boxKey).toBe("mac")
    expect(started[0].workdir).toBe("~")
    expect(started[0].command).toContain("OPENCODE_TASK_ID='" + result.task_id + "'")
    expect(started[0].command).toContain("echo hi")
    // macOS has no systemd user slices: the command runs plain.
    expect(started[0].command).not.toContain("systemd-run")

    expect(result.status).toBe("done")
    expect(result.exited).toBe(true)
    expect(result.exit_code).toBe(0)
    expect(result.output_tail).toContain("hello from the box")
    expect(result.lease_released).toBe(true)
    expect(db.getTask(result.task_id!)?.status).toBe("done")
    expect(db.listTasks({ activeOnly: true })).toHaveLength(0)
    // Rule 6: a clean exit is swept before boxes.run returns, not skipped.
    expect(calls.some((call) => call.boxKey === "mac" && call.script.includes("CLEANED="))).toBe(true)
    expect(db.getBox("mac")?.needs_clean).toBe(0)
  })

  test("wraps a Linux worker's command in its opencode-task slice", async () => {
    const { broker, db, started } = await ready({
      exitCode: 0,
      finishAfterPolls: 1,
      paired: [
        {
          id: "worker-1",
          status: { type: "online", os: "Linux", arch: "x64", version: "1.4.2" },
        },
      ],
    })

    const result = await broker.run({ command: "echo linux", wait_ms: 1_000 })

    expect(result.ok).toBe(true)
    expect(result.box).toBe("worker-1")
    expect(started).toHaveLength(1)
    expect(started[0].command).toContain("OPENCODE_TASK_ID='" + result.task_id + "'")
    expect(started[0].command).toContain("opencode-task-")
    expect(started[0].command).toContain("systemd-run --user --quiet --scope --slice=")
    expect(started[0].command).toContain("echo linux")
    expect(db.getTask(result.task_id!)?.status).toBe("done")
  })

  test("releases failed and returns the exit code on exit 1", async () => {
    const { broker, db } = await ready({ exitCode: 1, finishAfterPolls: 1 })

    const result = await broker.run({ command: "false", wait_ms: 1_000 })

    expect(result.ok).toBe(true)
    expect(result.status).toBe("failed")
    expect(result.exited).toBe(true)
    expect(result.exit_code).toBe(1)
    expect(result.lease_released).toBe(true)
    expect(db.getTask(result.task_id!)?.status).toBe("failed")
    expect(db.getTask(result.task_id!)?.error).toBe("exit 1")
  })

  test("wait_ms 0 leaves it running and the reaper releases it once the shell exits", async () => {
    const { broker, db } = await ready({ exitCode: 0, finishAfterPolls: 1 })

    const result = await broker.run({ command: "sleep 5", wait_ms: 0 })
    expect(result.ok).toBe(true)
    expect(result.status).toBe("running")
    expect(result.exited).toBe(false)
    expect(result.lease_released).toBe(false)
    expect(result.output_tail).toBeNull()
    expect(result.shell_id).not.toBeNull()
    expect(db.getTask(result.task_id!)?.status).toBe("running")
    expect(db.getTask(result.task_id!)?.shell_id).toBe(result.shell_id)

    const reaped = await broker.reapTasks()
    expect(reaped.released).toBe(1)
    const released = db.getTask(result.task_id!)
    expect(released?.status).toBe("done")
    expect(released?.ended_at_ms).not.toBeNull()
    expect(db.listTasks({ activeOnly: true })).toHaveLength(0)
  })

  test("a shell.exited event releases a boxes.run lease immediately with no grace", async () => {
    const { broker, db } = await ready({ exitCode: 0, finishAfterPolls: 1 })

    const result = await broker.run({ command: "sleep 5", wait_ms: 0 })
    expect(result.status).toBe("running")
    broker.handleShellEvent("exited", { id: result.shell_id!, exitCode: 0, status: "exited" })

    const task = db.getTask(result.task_id!)!
    expect(task.status).toBe("done")
    expect(task.ended_at_ms).not.toBeNull()
    expect(db.listTasks({ activeOnly: true })).toHaveLength(0)
    await Bun.sleep(20)
  })

  test("a shell.deleted event fails a boxes.run lease immediately", async () => {
    const { broker, db } = await ready({ exitCode: 0, finishAfterPolls: 1 })

    const result = await broker.run({ command: "sleep 5", wait_ms: 0 })
    broker.handleShellEvent("deleted", { id: result.shell_id!, status: "killed" })

    expect(db.getTask(result.task_id!)?.status).toBe("failed")
    expect(db.listTasks({ activeOnly: true })).toHaveLength(0)
    await Bun.sleep(20)
  })

  test("releases the lease immediately when startShell throws", async () => {
    const { broker, db } = await ready({ startShellError: "no shell for you" })

    const result = await broker.run({ command: "echo hi" })

    expect(result.ok).toBe(false)
    expect(result.box).toBe("mac")
    expect(result.shell_id).toBeNull()
    expect(result.status).toBe("failed")
    expect(result.exited).toBe(true)
    expect(result.lease_released).toBe(true)
    expect(result.reason).toContain("failed to start shell")
    expect(result.reason).toContain("no shell for you")
    expect(db.getTask(result.task_id!)?.status).toBe("failed")
    expect(db.listTasks({ activeOnly: true })).toHaveLength(0)
  })

  test("requires a non-empty command", async () => {
    const { broker, started } = await ready()

    const result = await broker.run({ command: "   " } as any)

    expect(result.ok).toBe(false)
    expect(result.reason).toBe("command is required")
    expect(result.task_id).toBeNull()
    expect(started).toHaveLength(0)
  })

  test("returns an existing claim without starting a second shell", async () => {
    const { broker, started } = await ready({ exitCode: 0, finishAfterPolls: 1 })
    const first = broker.pick({ title: "claimed", claim_key: "run-claim" })
    expect(first.ok).toBe(true)

    const result = await broker.run({ command: "echo hi", claim_key: "run-claim" })

    expect(result.ok).toBe(true)
    expect(result.task_id).toBe(first.task!.id)
    expect(result.reason).toBe("existing claim for claim_key")
    expect(result.lease_released).toBe(false)
    expect(started).toHaveLength(0)
  })
})

describe("wrapShellCommandForSession", () => {
  function linuxBroker() {
    const transport: BoxTransportRunner = {
      async getServerInfo() {
        return { hostname: "fleet-host" }
      },
      async listPairedMachines() {
        return [
          {
            id: "worker-1",
            status: { type: "online", os: "Linux", arch: "x64", version: "1.4.2" },
          },
        ] as PairedMachineInfo[]
      },
      async runOnBox(box, script) {
        if (script.includes("emit_repo")) return ""
        if (script.includes("ALIVE=")) return "ALIVE=0\n"
        return tierAOutput(box.key)
      },
      async getSessionParent(sessionId: string) {
        return sessionId === "ses_child" ? "ses_owner" : null
      },
    }
    const db = openDb()
    const broker = createBroker({ db, transport, poll: false })
    return { broker, db, transport }
  }

  test("wraps for the owner and a descendant session, leaves unrelated sessions untouched", async () => {
    const { broker } = linuxBroker()
    await broker.refresh({ repos: true })
    const picked = broker.pick({ title: "manual", caller_session: "ses_owner" })
    expect(picked.ok).toBe(true)
    expect(picked.task?.box_key).toBe("worker-1")
    const taskId = picked.task!.id

    const own = await broker.wrapShellCommandForSession!("worker-1", "ses_owner", "echo hi")
    expect(own).toContain("OPENCODE_TASK_ID='" + taskId + "'")
    expect(own).toContain("opencode-task-")
    expect(own).toContain("systemd-run")
    expect(own).toContain("echo hi")

    // A subagent's child session is owned by the picking session.
    const child = await broker.wrapShellCommandForSession!("worker-1", "ses_child", "echo child")
    expect(child).toContain("OPENCODE_TASK_ID='" + taskId + "'")

    const unrelated = await broker.wrapShellCommandForSession!("worker-1", "ses_other", "echo other")
    expect(unrelated).toBe("echo other")

    // An already scoped command is never wrapped twice.
    const tagged = "export OPENCODE_TASK_ID='x'; echo tagged"
    expect(await broker.wrapShellCommandForSession!("worker-1", "ses_owner", tagged)).toBe(tagged)
  })

  test("leaves Darwin commands and released leases untouched", async () => {
    const darwin = makeBroker()
    await darwin.broker.refresh({ repos: true })
    const macPick = darwin.broker.pick({ title: "mac manual", caller_session: "ses_owner" })
    expect(macPick.task?.box_key).toBe("mac")
    expect(await darwin.broker.wrapShellCommandForSession!("mac", "ses_owner", "echo hi")).toBe("echo hi")

    const { broker } = linuxBroker()
    await broker.refresh({ repos: true })
    const picked = broker.pick({ title: "manual", caller_session: "ses_owner" })
    broker.release(picked.task!.id)
    await broker.cleanupTask?.("worker-1", picked.task!.id)
    expect(await broker.wrapShellCommandForSession!("worker-1", "ses_owner", "echo hi")).toBe("echo hi")
  })
})

describe("reapTasks", () => {
  function fakeClock(start = 2_000_000) {
    let ms = start
    return {
      now: () => ms,
      sleep: async (advance: number) => {
        ms += advance
      },
      advance: (advance: number) => {
        ms += advance
      },
    }
  }

  function liveShellBroker() {
    const clock = fakeClock()
    let outputSize = 0
    const transport: BoxTransportRunner = {
      async getServerInfo() {
        return { hostname: "fleet-host" }
      },
      async listPairedMachines() {
        return defaultPairedMachines()
      },
      async runOnBox(box, script) {
        if (script.includes("emit_repo")) return tierBOutput(box.key)
        if (script.includes("ALIVE=")) return "ALIVE=1\n"
        // A quiet CPU: the shell is alive but not working.
        return tierAOutput(box.key).replace("cpu_percent=12.5", "cpu_percent=1")
      },
      async getShell() {
        return { status: "running", exitCode: null }
      },
      async readShellOutput(_shellId, opts = {}) {
        return { output: "", cursor: opts.cursor ?? outputSize, size: outputSize }
      },
    }
    const db = openDb()
    const broker = createBroker({ db, transport, poll: false, now: clock.now, sleep: clock.sleep })
    return {
      broker,
      db,
      clock,
      setOutputSize: (size: number) => {
        outputSize = size
      },
    }
  }

  function manualClaimBroker(options: { alive: "ALIVE=1" | "ALIVE=0"; killFailures: number }) {
    const clock = fakeClock()
    let killAttempts = 0
    const aliveScripts: string[] = []
    const killScripts: string[] = []
    const transport: BoxTransportRunner = {
      async getServerInfo() {
        return { hostname: "fleet-host" }
      },
      async listPairedMachines() {
        return defaultPairedMachines()
      },
      async runOnBox(box, script) {
        if (script.includes("emit_repo")) return tierBOutput(box.key)
        if (script.includes("CLEANED=")) {
          killAttempts += 1
          killScripts.push(script)
          if (killAttempts <= options.killFailures) throw new Error("kill failed")
          return "CLEANED=1\n"
        }
        if (script.includes("ALIVE=")) {
          aliveScripts.push(script)
          return options.alive + "\n"
        }
        return tierAOutput(box.key)
      },
    }
    const db = openDb()
    const broker = createBroker({ db, transport, poll: false, now: clock.now, sleep: clock.sleep })
    return {
      broker,
      db,
      clock,
      aliveScripts,
      killScripts,
      killAttempts: () => killAttempts,
    }
  }

  test("never expires a live bound shell and flags hung only after 15m of silence and low CPU", async () => {
    const context = liveShellBroker()
    await context.broker.refresh({ repos: true })

    const picked = context.broker.pick({ title: "long job" })
    expect(picked.ok).toBe(true)
    const taskId = picked.task!.id
    context.db.bindShell(taskId, "sh_live", context.clock.now())
    context.db.updateTaskProgress(taskId, 5, context.clock.now())
    context.setOutputSize(5)

    // 16 minutes with no new output, on a quiet box.
    context.clock.advance(16 * 60 * 1000)
    const first = await context.broker.reapTasks()
    expect(first.released).toBe(0)
    expect(first.expired).toBe(0)
    expect(first.hung).toBe(1)

    const hung = context.db.getTask(taskId)!
    expect(hung.status).toBe("running")
    expect(hung.shell_id).toBe("sh_live")
    expect(hung.hung_since_ms).not.toBeNull()
    expect(hung.hung_reason).toContain("no output")
    // The lease is kept (and renewed), never handed to another task.
    expect(hung.lease_expires_at_ms).toBeGreaterThan(context.clock.now())

    // New output clears the hung flag and records progress.
    context.setOutputSize(9)
    context.clock.advance(1_000)
    const second = await context.broker.reapTasks()
    expect(second.released).toBe(0)
    expect(second.expired).toBe(0)
    const recovered = context.db.getTask(taskId)!
    expect(recovered.status).toBe("running")
    expect(recovered.hung_since_ms).toBeNull()
    expect(recovered.last_output_size).toBe(9)
  })

  test("renews an idle manual claim whose process is still alive (ALIVE=1)", async () => {
    const context = manualClaimBroker({ alive: "ALIVE=1", killFailures: 0 })
    await context.broker.refresh({ repos: true })
    const picked = context.broker.pick({ title: "manual job" })
    expect(picked.ok).toBe(true)
    const taskId = picked.task!.id

    // Past the 15m lease, but the box still runs the tagged process.
    context.clock.advance(16 * 60 * 1000)
    await context.broker.refresh({ repos: false })
    const result = await context.broker.reapTasks()

    expect(result.expired).toBe(0)
    const task = context.db.getTask(taskId)!
    // The manual claim is left active (only its lease moves forward).
    expect(task.status === "claimed" || task.status === "running").toBe(true)
    expect(task.lease_expires_at_ms).toBeGreaterThan(context.clock.now())
    expect(context.aliveScripts).toHaveLength(1)
    // Liveness checks the task's cgroup, Docker labels and /proc fallback.
    expect(context.aliveScripts[0]).toContain("cgroup.procs")
    expect(context.aliveScripts[0]).toContain("label=opencode.task")
  })

  test("expires an idle manual claim only at ALIVE=0, flags the box, then kills leftovers and clears it", async () => {
    const context = manualClaimBroker({ alive: "ALIVE=0", killFailures: 2 })
    await context.broker.refresh({ repos: true })
    const picked = context.broker.pick({ title: "manual job" })
    expect(picked.ok).toBe(true)
    const taskId = picked.task!.id

    context.clock.advance(16 * 60 * 1000)
    await context.broker.refresh({ repos: false })

    const first = await context.broker.reapTasks()
    expect(first.expired).toBe(1)
    expect(first.cleaned).toBe(0)
    expect(context.db.getTask(taskId)?.status).toBe("expired")
    expect(context.db.listTasks({ activeOnly: true })).toHaveLength(0)

    // The box is now dirty and excluded from pick.
    expect(context.db.getBox("mac")?.needs_clean).toBe(1)
    const refused = context.broker.pick({ title: "reuse" })
    expect(refused.ok).toBe(false)
    expect(refused.reason).toContain("needs cleanup")

    // The next pass retries the kill, then clears the flag.
    const second = await context.broker.reapTasks()
    expect(second.cleaned).toBe(1)
    expect(context.db.getBox("mac")?.needs_clean).toBe(0)
    expect(context.killAttempts()).toBeGreaterThanOrEqual(3)
    expect(context.killScripts.some((script) => script.includes(taskId))).toBe(true)
    // Cleanup stops the slice and removes the task's labeled Docker objects.
    expect(context.killScripts[0]).toContain("systemctl --user stop")
    expect(context.killScripts[0]).toContain("label=opencode.task")

    const reuse = context.broker.pick({ title: "reuse" })
    expect(reuse.ok).toBe(true)
    expect(reuse.selected?.box_key).toBe("mac")
  })
})

describe("shared broker", () => {
  test("same dbPath shares one broker and the last release closes it", () => {
    const dir = mkdtempSync(path.join(tmpdir(), "poller-shared-"))
    const dbPath = path.join(dir, "fleet.db")
    const opts: PluginOptions = { dbPath, poll: false, boxesFile: path.join(dir, "missing-boxes.json") }

    const first = getSharedBroker(opts)
    const second = getSharedBroker(opts)
    expect(second.broker).toBe(first.broker)
    expect(first.broker.dbPath).toBe(dbPath)
    expect(first.broker.getSnapshot().boxes.map((box) => box.key)).toContain("local")

    first.releaseRef()
    // One reference is still held, so the connection stays open.
    expect(second.broker.getSnapshot().boxes.length).toBeGreaterThanOrEqual(1)

    second.releaseRef()
    expect(() => second.broker.db.getBox("local")).toThrow()

    // A later acquisition opens a fresh broker on the same file.
    const third = getSharedBroker(opts)
    expect(third.broker).not.toBe(first.broker)
    third.releaseRef()

    rmSync(dir, { recursive: true, force: true })
  })

  test("a newer generation disposing its entry keeps an older Location's poller alive", () => {
    const dir = mkdtempSync(path.join(tmpdir(), "poller-shared-gen-"))
    const dbPath = path.join(dir, "fleet.db")
    const opts: PluginOptions = { dbPath, poll: true, boxesFile: path.join(dir, "missing-boxes.json") }
    const registry = __sharedBrokerRegistryForTests()
    const key = path.resolve(dbPath)

    const location1 = getSharedBroker(opts)
    const firstEntry = registry.get(key)!
    expect(firstEntry).toBeDefined()

    // A hot reload loads a second module generation, whose first acquire
    // replaces the entry and stops the old broker's timers.
    firstEntry.gen = Symbol("other-generation")
    const location2 = getSharedBroker(opts)
    const secondEntry = registry.get(key)!
    expect(secondEntry).not.toBe(firstEntry)

    // The newer generation disposes while location1 is still alive: its ref
    // count must not drop the older Location's reference.
    location2.releaseRef()
    expect(registry.get(key)).toBeDefined()
    let snapshot = location1.broker.snapshot()
    expect(snapshot.polling).toBe(true)
    expect(snapshot.poll_stalled).toBe(false)
    expect(snapshot.poll_stall_reason).toBeNull()

    // Only the last holder across all generations stops the shared broker.
    location1.releaseRef()
    expect(registry.get(key)).toBeUndefined()
    expect(secondEntry.broker.isPolling?.()).toBe(false)
    expect(() => location1.broker.snapshot()).toThrow()

    try { firstEntry.broker.db.close() } catch {}
    rmSync(dir, { recursive: true, force: true })
  })

  test("releasing the first holder still revives and self-heals for the second", () => {
    const dir = mkdtempSync(path.join(tmpdir(), "poller-shared-revive-"))
    const dbPath = path.join(dir, "fleet.db")
    const opts: PluginOptions = { dbPath, poll: true, boxesFile: path.join(dir, "missing-boxes.json") }
    const registry = __sharedBrokerRegistryForTests()
    const key = path.resolve(dbPath)

    const locationA = getSharedBroker(opts)
    const locationB = getSharedBroker(opts)
    expect(locationB.broker).toBe(locationA.broker)

    // Location A releases first; Location B still keeps the entry alive.
    locationA.releaseRef()
    expect(registry.get(key)).toBeDefined()

    // Anything stops the timer while B is live: B's next access restarts it.
    registry.get(key)!.broker.stop()
    let snapshot = locationB.broker.snapshot()
    expect(snapshot.polling).toBe(true)
    expect(snapshot.poll_stalled).toBe(false)

    // A hot-reloaded generation disposes the entry outright: B revives it even
    // though A already released.
    registry.delete(key)
    snapshot = locationB.broker.snapshot()
    expect(snapshot.polling).toBe(true)
    expect(snapshot.poll_stalled).toBe(false)
    expect(registry.get(key)).toBeDefined()

    locationB.releaseRef()
    expect(registry.get(key)).toBeUndefined()
    expect(() => locationB.broker.db.getBox("local")).toThrow()

    rmSync(dir, { recursive: true, force: true })
  })

  function copyPluginSources(destRoot: string, includeEntry = false): {
    serverDir: string
    pollerFile: string
    entryFile: string | null
    files: string[]
  } {
    const serverDir = path.join(destRoot, "server")
    mkdirSync(serverDir, { recursive: true })
    const files: string[] = []
    for (const name of readdirSync(import.meta.dir)) {
      if (!name.endsWith(".ts") || name.endsWith(".test.ts")) continue
      const dest = path.join(serverDir, name)
      copyFileSync(path.join(import.meta.dir, name), dest)
      files.push(dest)
    }
    let entryFile: string | null = null
    if (includeEntry) {
      entryFile = path.join(destRoot, "server.ts")
      copyFileSync(path.resolve(import.meta.dir, "..", "server.ts"), entryFile)
      files.push(entryFile)
    }
    return { serverDir, pollerFile: path.join(serverDir, "poller.ts"), entryFile, files }
  }

  function evictCache(files: readonly string[]): void {
    for (const file of files) delete require.cache[file]
  }

  function sharedListenersForTests(): Map<string, unknown> | undefined {
    return (globalThis as unknown as Record<string, unknown>).__opencodeMachinesListeners as
      | Map<string, unknown>
      | undefined
  }

  test("re-evaluating the same source revision shares one broker and preserves listeners, shells, and in-flight state", async () => {
    const dir = realpathSync(mkdtempSync(path.join(tmpdir(), "poller-shared-same-")))
    const copied = copyPluginSources(path.join(dir, "plugin"))
    const querySpec = copied.pollerFile + "?__opencode_reload=2"
    const dbPath = path.join(dir, "fleet.db")
    const key = path.resolve(dbPath)
    const opts: PluginOptions = {
      dbPath,
      poll: false,
      boxesFile: path.join(dir, "missing-boxes.json"),
      serverUrl: "http://127.0.0.1:9",
    }
    const registry = __sharedBrokerRegistryForTests()
    const holders = __sharedBrokerHoldersForTests()
    const handles: Array<{ releaseRef(): void }> = []
    let waiting: Promise<any> | null = null
    try {
      const mod1 = await import(pathToFileURL(copied.pollerFile).href)
      const loc1 = mod1.getSharedBroker(opts)
      handles.push(loc1)
      const firstEntry = registry.get(key)!
      expect(firstEntry).toBeDefined()
      expect(Symbol.keyFor(firstEntry.gen!)).toMatch(/^opencode-machines-broker-gen:[0-9a-f]{64}$/)

      let stopCalls = 0
      const origStop = firstEntry.broker.stop
      firstEntry.broker.stop = () => {
        stopCalls += 1
        origStop()
      }

      let loc1Changes = 0
      const off1 = loc1.broker.onChange(() => {
        loc1Changes += 1
      })

      const box = loc1.broker.register({ key: "worker-1", transport: "paired" })
      const task = loc1.broker.db.claimTask({
        boxId: box.id,
        title: "manual work",
        ownerSession: "ses_owner",
        graceSec: 600,
        nowMs: Date.now() - 2_000,
      }).task
      loc1.broker.handleShellEvent("created", { id: "sh_live", sessionID: "ses_owner", cwd: "worker-1:~/projects" })
      expect(
        await loc1.broker.beginToolActivity({ callId: "call_live", sessionId: "ses_owner", boxKeys: ["worker-1"] }),
      ).toEqual([task.id])
      waiting = loc1.broker.pickOrWait({ title: "queued", caller_session: "ses_wait", queue: true, queue_wait_ms: 60_000 })
      const waitId = loc1.broker.listWaitQueue()[0]!.id

      // Location 2: evict the whole module graph from require.cache (Bun plugin loader).
      evictCache(copied.files)
      const mod2 = await import(pathToFileURL(copied.pollerFile).href)
      expect(mod2.getSharedBroker).not.toBe(mod1.getSharedBroker)
      const loc2 = mod2.getSharedBroker(opts)
      handles.push(loc2)

      // Location 3: reload query string (Node-style cache busting).
      const mod3 = await import(querySpec)
      expect(mod3.getSharedBroker).not.toBe(mod2.getSharedBroker)
      const loc3 = mod3.getSharedBroker(opts)
      handles.push(loc3)

      // Location 4: editing a file outside poller.ts's import graph must not swap the broker.
      const rpcFile = path.join(copied.serverDir, "rpc.ts")
      writeFileSync(rpcFile, readFileSync(rpcFile, "utf8") + "\n// unrelated edit\n")
      evictCache(copied.files)
      const mod4 = await import(pathToFileURL(copied.pollerFile).href)
      expect(mod4.getSharedBroker).not.toBe(mod3.getSharedBroker)
      const loc4 = mod4.getSharedBroker(opts)
      handles.push(loc4)

      expect(registry.get(key)).toBe(firstEntry)
      expect(registry.get(key)!.broker).toBe(firstEntry.broker)
      expect(registry.get(key)!.refs).toBe(4)
      expect(loc2.broker).toBe(loc1.broker)
      expect(loc3.broker).toBe(loc1.broker)
      expect(loc4.broker).toBe(loc1.broker)
      expect(stopCalls).toBe(0)
      expect(loc2.broker.listWaitQueue().map((entry: any) => [entry.id, entry.state])).toEqual([[waitId, "attached"]])

      // Existing and new listeners both fire once per mutation without duplication.
      let loc2Changes = 0
      const off2 = loc2.broker.onChange(() => {
        loc2Changes += 1
      })
      const before = loc1Changes
      loc2.broker.register({ key: "worker-2", transport: "ssh", address: "worker-2.example" })
      expect(loc1Changes - before).toBe(1)
      expect(loc2Changes).toBe(1)

      // Running shell and in-flight tool activity survived all re-evaluations.
      loc2.broker.handleShellEvent("exited", { id: "sh_live", exitCode: 7, status: "exited" })
      expect(loc2.broker.db.getTask(task.id)?.last_exit_code).toBe(7)
      const claimDuringTool = loc2.broker
        .snapshot()
        .boxes.find((b: any) => b.key === "worker-1")!
        .claims.find((c: any) => c.task_id === task.id)!
      expect(claimDuringTool.grace_remaining_sec).toBeNull()

      // Omit sessionId/boxKeys so only the preserved in-flight entry can match.
      expect(await loc2.broker.endToolActivity({ callId: "call_live" })).toEqual([task.id])
      const claimAfterTool = loc2.broker
        .snapshot()
        .boxes.find((b: any) => b.key === "worker-1")!
        .claims.find((c: any) => c.task_id === task.id)!
      expect(typeof claimAfterTool.grace_remaining_sec).toBe("number")

      off2()
      loc2.releaseRef()
      loc3.releaseRef()
      loc4.releaseRef()
      expect(stopCalls).toBe(0)
      expect(registry.get(key)!.refs).toBe(1)

      off1()
      expect(sharedListenersForTests()?.has(key) ?? false).toBe(false)
      loc1.releaseRef()
      expect(stopCalls).toBe(1)
      expect(registry.has(key)).toBe(false)
      expect(holders.has(key)).toBe(false)

      const stoppedWait = await waiting
      waiting = null
      expect(stoppedWait.ok).toBe(false)
      expect(stoppedWait.reason).toBe("broker stopped")
      expect(stoppedWait.retryable).toBe(true)
    } finally {
      for (const handle of handles) {
        try { handle.releaseRef() } catch {}
      }
      if (waiting) await waiting.catch(() => {})
      evictCache([...copied.files, querySpec])
      rmSync(dir, { recursive: true, force: true })
    }
  })

  test("real source upgrades replace once, hand off listeners, ignore stale downgrades, and allow rollbacks", async () => {
    const dir = realpathSync(mkdtempSync(path.join(tmpdir(), "poller-shared-upgrade-")))
    // Nest under node_modules to verify package installs still fingerprint local dependencies.
    const copied = copyPluginSources(path.join(dir, "node_modules", "opencode-boxes"))
    const rankFile = path.join(copied.serverDir, "rank.ts")
    const origRank = readFileSync(rankFile, "utf8")
    const origPoller = readFileSync(copied.pollerFile, "utf8")
    const dbPath = path.join(dir, "fleet.db")
    const key = path.resolve(dbPath)
    const opts: PluginOptions = {
      dbPath,
      poll: false,
      boxesFile: path.join(dir, "missing-boxes.json"),
      serverUrl: "http://127.0.0.1:9",
    }
    const registry = __sharedBrokerRegistryForTests()
    const holders = __sharedBrokerHoldersForTests()
    const handles: Array<{ releaseRef(): void }> = []
    const brokers: Array<{ stop(): void; db: { close(): void } }> = []
    try {
      const mod1 = await import(pathToFileURL(copied.pollerFile).href)
      const loc1 = mod1.getSharedBroker(opts)
      handles.push(loc1)
      const entry1 = registry.get(key)!
      brokers.push(entry1.broker)

      let fn1Calls = 0
      const offBad = loc1.broker.onChange(() => {
        throw new Error("broken subscriber")
      })
      const off1 = loc1.broker.onChange(() => {
        fn1Calls += 1
      })

      // Edit a transitive dependency (rank.ts) -> real upgrade to v2.
      writeFileSync(rankFile, origRank + "\nexport const __upgrade_marker_v2 = 2\n")
      evictCache(copied.files)
      const mod2 = await import(pathToFileURL(copied.pollerFile).href)
      const loc2 = mod2.getSharedBroker(opts)
      handles.push(loc2)
      const entry2 = registry.get(key)!
      brokers.push(entry2.broker)

      expect(entry2).not.toBe(entry1)
      expect(entry2.broker).not.toBe(entry1.broker)
      expect(entry2.gen).not.toBe(entry1.gen)
      expect(entry2.refs).toBe(2)
      expect((await entry1.broker.pickOrWait({ title: "stopped", queue: true })).reason).toBe("broker stopped")

      // Listener from v1 fires on v2 immediately without touching loc1.broker first,
      // and is detached from the superseded v1 broker.
      loc2.broker.register({ key: "w-v2", transport: "ssh", address: "w-v2.example" })
      expect(fn1Calls).toBe(1)
      entry1.broker.register({ key: "w-stale", transport: "ssh", address: "w-stale.example" })
      expect(fn1Calls).toBe(1)

      let fn2Calls = 0
      const off2 = loc2.broker.onChange(() => {
        fn2Calls += 1
      })

      // Another Location loading the same v2 revision shares entry2 without a second swap.
      evictCache(copied.files)
      const mod2b = await import(pathToFileURL(copied.pollerFile).href)
      expect(mod2b.getSharedBroker).not.toBe(mod2.getSharedBroker)
      const loc2b = mod2b.getSharedBroker(opts)
      handles.push(loc2b)
      expect(registry.get(key)).toBe(entry2)
      expect(entry2.refs).toBe(3)

      // An already-evaluated older module must not downgrade v2 back to v1.
      const locStale = mod1.getSharedBroker(opts)
      expect(registry.get(key)).toBe(entry2)
      expect(entry2.refs).toBe(4)
      locStale.releaseRef()
      expect(entry2.refs).toBe(3)

      // Edit poller.ts itself -> real upgrade to v3; both listeners move over.
      writeFileSync(copied.pollerFile, origPoller + "\nexport const __upgrade_marker_v3 = 3\n")
      evictCache(copied.files)
      const mod3 = await import(pathToFileURL(copied.pollerFile).href)
      const loc3 = mod3.getSharedBroker(opts)
      handles.push(loc3)
      const entry3 = registry.get(key)!
      brokers.push(entry3.broker)
      expect(entry3).not.toBe(entry2)

      loc3.broker.register({ key: "w-v3", transport: "ssh", address: "w-v3.example" })
      expect(fn1Calls).toBe(2)
      expect(fn2Calls).toBe(1)

      // Original unsubscribe callback from v1 removes fn1 from v3 without affecting fn2.
      off1()
      off1()
      offBad()
      loc3.broker.register({ key: "w-v3b", transport: "ssh", address: "w-v3b.example" })
      expect(fn1Calls).toBe(2)
      expect(fn2Calls).toBe(2)

      // A freshly evaluated rollback to v1 sources replaces v3 and keeps fn2 attached.
      writeFileSync(rankFile, origRank)
      writeFileSync(copied.pollerFile, origPoller)
      evictCache(copied.files)
      const mod4 = await import(pathToFileURL(copied.pollerFile).href)
      const loc4 = mod4.getSharedBroker(opts)
      handles.push(loc4)
      const entry4 = registry.get(key)!
      brokers.push(entry4.broker)
      expect(entry4).not.toBe(entry3)
      expect(entry4.gen).toBe(entry1.gen)

      loc4.broker.register({ key: "w-v1-again", transport: "ssh", address: "w-v1-again.example" })
      expect(fn2Calls).toBe(3)

      off2()
      loc2.releaseRef()
      loc2b.releaseRef()
      loc3.releaseRef()
      loc4.releaseRef()
      expect(registry.get(key)).toBe(entry4)
      expect(entry4.refs).toBe(1)

      loc1.releaseRef()
      expect(registry.has(key)).toBe(false)
      expect(holders.has(key)).toBe(false)
      expect(sharedListenersForTests()?.has(key) ?? false).toBe(false)
    } finally {
      for (const handle of handles) {
        try { handle.releaseRef() } catch {}
      }
      for (const broker of brokers) {
        try { broker.stop() } catch {}
        try { broker.db.close() } catch {}
      }
      evictCache(copied.files)
      rmSync(dir, { recursive: true, force: true })
    }
  })

  test("shared listeners follow manual swaps and revivals, clear on last release, and isolate late unsubscribes", () => {
    const dir = mkdtempSync(path.join(tmpdir(), "poller-shared-listeners-"))
    const dbPath = path.join(dir, "fleet.db")
    const key = path.resolve(dbPath)
    const opts: PluginOptions = { dbPath, poll: false, boxesFile: path.join(dir, "missing-boxes.json") }
    const registry = __sharedBrokerRegistryForTests()
    const holders = __sharedBrokerHoldersForTests()
    const extra: Array<ReturnType<typeof createBroker>> = []
    try {
      const loc1 = getSharedBroker(opts)
      const initial = registry.get(key)!
      extra.push(initial.broker)

      let fn1Calls = 0
      const off1 = loc1.broker.onChange(() => {
        fn1Calls += 1
      })

      // Manual registry replacement re-attaches on next proxy access and detaches the old broker.
      const swapped = createBroker(opts)
      extra.push(swapped)
      registry.set(key, { broker: swapped, refs: initial.refs, gen: initial.gen })
      loc1.broker.register({ key: "w-swap", transport: "ssh", address: "w-swap.example" })
      expect(fn1Calls).toBe(1)
      initial.broker.register({ key: "w-old", transport: "ssh", address: "w-old.example" })
      expect(fn1Calls).toBe(1)

      // Revival after registry deletion re-attaches existing listeners immediately.
      registry.delete(key)
      loc1.broker.register({ key: "w-revived", transport: "ssh", address: "w-revived.example" })
      expect(fn1Calls).toBe(2)

      // Releasing the last holder without calling off1() drops the listener entry.
      loc1.releaseRef()
      expect(registry.has(key)).toBe(false)
      expect(holders.has(key)).toBe(false)
      expect(sharedListenersForTests()?.has(key) ?? false).toBe(false)

      // A fresh broker on the same dbPath does not inherit fn1, and a late off1() does not drop fn2.
      const loc2 = getSharedBroker(opts)
      let fn2Calls = 0
      const off2 = loc2.broker.onChange(() => {
        fn2Calls += 1
      })
      off1()
      loc2.broker.register({ key: "w-fresh", transport: "ssh", address: "w-fresh.example" })
      expect(fn1Calls).toBe(2)
      expect(fn2Calls).toBe(1)

      off2()
      expect(sharedListenersForTests()?.has(key) ?? false).toBe(false)
      loc2.releaseRef()
    } finally {
      for (const broker of extra) {
        try { broker.stop() } catch {}
        try { broker.db.close() } catch {}
      }
      rmSync(dir, { recursive: true, force: true })
    }
  })

  test("failed install or upgrade does not leak a holder and keeps a surviving broker usable", async () => {
    const dir = realpathSync(mkdtempSync(path.join(tmpdir(), "poller-shared-fail-")))
    const holders = __sharedBrokerHoldersForTests()
    const registry = __sharedBrokerRegistryForTests()

    const copied = copyPluginSources(path.join(dir, "plugin"))
    const dbPath = path.join(dir, "fleet.db")
    const key = path.resolve(dbPath)
    const opts: PluginOptions = { dbPath, poll: false, boxesFile: path.join(dir, "missing-boxes.json") }
    let loc1: { broker: any; releaseRef(): void } | null = null
    try {
      // Initial open failure: parent path is a regular file.
      const blocker = path.join(dir, "not-a-dir")
      writeFileSync(blocker, "x")
      const badDbPath = path.join(blocker, "fleet.db")
      expect(() => getSharedBroker({ dbPath: badDbPath, poll: false })).toThrow()
      expect(holders.has(path.resolve(badDbPath))).toBe(false)
      expect(registry.has(path.resolve(badDbPath))).toBe(false)

      // Upgrade failure: previous broker stays registered, restarted, and subscribed.
      const mod1 = await import(pathToFileURL(copied.pollerFile).href)
      loc1 = mod1.getSharedBroker(opts)
      const entry1 = registry.get(key)!
      let changes = 0
      const off1 = loc1!.broker.onChange(() => {
        changes += 1
      })

      const src = readFileSync(copied.pollerFile, "utf8")
      const needle = "const now = opts.now ?? (() => Date.now())"
      expect(src).toContain(needle)
      writeFileSync(copied.pollerFile, src.replace(needle, 'throw new Error("upgrade boom")\n  ' + needle))
      evictCache(copied.files)
      const modBroken = await import(pathToFileURL(copied.pollerFile).href)

      expect(() => modBroken.getSharedBroker(opts)).toThrow("upgrade boom")
      expect(registry.get(key)).toBe(entry1)
      expect(holders.get(key)?.size).toBe(1)

      // Previous broker was restarted (not left permanently stopped) and still notifies loc1.
      const waitRes = await loc1!.broker.pickOrWait({ title: "still-live", queue: false })
      expect(waitRes.reason).not.toBe("broker stopped")
      loc1!.broker.register({ key: "w-after-fail", transport: "ssh", address: "w-after-fail.example" })
      expect(changes).toBe(1)

      off1()
      loc1!.releaseRef()
      loc1 = null
      expect(registry.has(key)).toBe(false)
      expect(holders.has(key)).toBe(false)
    } finally {
      try { loc1?.releaseRef() } catch {}
      evictCache(copied.files)
      rmSync(dir, { recursive: true, force: true })
    }
  })

  test("plugin.setup shares one broker across re-evaluated Locations and keeps RPC change events on upgrade", async () => {
    const dir = realpathSync(mkdtempSync(path.join(tmpdir(), "poller-plugin-locs-")))
    const copied = copyPluginSources(path.join(dir, "plugin"), true)
    const rankFile = path.join(copied.serverDir, "rank.ts")
    const dbPath = path.join(dir, "fleet.db")
    const key = path.resolve(dbPath)
    const options: PluginOptions = {
      dbPath,
      poll: false,
      boxesFile: path.join(dir, "missing-boxes.json"),
      serverUrl: "http://127.0.0.1:9",
    }
    const registry = __sharedBrokerRegistryForTests()
    const cleanups: Array<() => Promise<void>> = []
    const extraBrokers: Array<{ stop(): void; db: { close(): void } }> = []

    const bootLocation = async () => {
      evictCache(copied.files)
      const mod = await import(pathToFileURL(copied.entryFile!).href)
      const emitted: Array<{ name: string; payload: any }> = []
      let notify: (() => void) | null = null
      let handlers: any = null
      const cleanup = await mod.default.setup({
        options,
        rpc: {
          register: async (_def: any, h: any) => {
            handlers = h
            return {
              events: {
                emit: (name: string, payload: any) => {
                  emitted.push({ name, payload })
                  notify?.()
                  notify = null
                },
              },
            }
          },
        },
      })
      const waitForEmit = async (count: number) => {
        const deadline = Date.now() + 2_000
        while (emitted.length < count) {
          const remaining = deadline - Date.now()
          if (remaining <= 0) throw new Error(`timed out waiting for ${count} emitted events (got ${emitted.length})`)
          await new Promise<void>((resolve) => {
            const timer = setTimeout(resolve, remaining)
            notify = () => {
              clearTimeout(timer)
              resolve()
            }
          })
        }
      }
      return { cleanup, emitted, handlers, waitForEmit }
    }

    try {
      const loc1 = await bootLocation()
      cleanups.push(loc1.cleanup)
      const entry1 = registry.get(key)!
      extraBrokers.push(entry1.broker)

      // Second Location loads the same revision after cache eviction: shares entry1.
      const loc2 = await bootLocation()
      cleanups.push(loc2.cleanup)
      expect(registry.get(key)).toBe(entry1)
      expect(entry1.refs).toBe(2)

      await loc2.handlers.register({ key: "w-1", transport: "ssh", address: "w-1.example" })
      await Promise.all([loc1.waitForEmit(1), loc2.waitForEmit(1)])
      expect(loc1.emitted[0]!.name).toBe("changed")
      expect(loc2.emitted[0]!.name).toBe("changed")

      // Location 2 reloads onto a real source upgrade while Location 1 stays open.
      cleanups.pop()
      await loc2.cleanup()
      expect(registry.get(key)).toBe(entry1)
      writeFileSync(rankFile, readFileSync(rankFile, "utf8") + "\nexport const __plugin_upgrade = 1\n")
      const loc2v2 = await bootLocation()
      cleanups.push(loc2v2.cleanup)
      const entry2 = registry.get(key)!
      extraBrokers.push(entry2.broker)
      expect(entry2).not.toBe(entry1)
      expect(entry2.refs).toBe(2)

      await loc2v2.handlers.register({ key: "w-2", transport: "ssh", address: "w-2.example" })
      await Promise.all([loc1.waitForEmit(2), loc2v2.waitForEmit(1)])
      expect(loc2.emitted).toHaveLength(1)

      while (cleanups.length > 0) await cleanups.pop()!()
      expect(registry.has(key)).toBe(false)
      expect(__sharedBrokerHoldersForTests().has(key)).toBe(false)
      expect(sharedListenersForTests()?.has(key) ?? false).toBe(false)
    } finally {
      while (cleanups.length > 0) {
        try { await cleanups.pop()!() } catch {}
      }
      for (const broker of extraBrokers) {
        try { broker.stop() } catch {}
        try { broker.db.close() } catch {}
      }
      evictCache(copied.files)
      rmSync(dir, { recursive: true, force: true })
    }
  })
})

describe("importBoxesFile", () => {
  test("loads SSH boxes from a JSON file", () => {
    const { broker, db } = makeBroker()
    const dir = mkdtempSync(path.join(tmpdir(), "poller-boxes-"))
    const file = path.join(dir, "boxes.json")
    writeFileSync(
      file,
      JSON.stringify([
        { key: "ssh-a", name: "Alpha", address: "a.example.ts.net", transport: "ssh", tags: ["gpu"] },
        { name: "ssh-b", host: "b.example.ts.net", scan_roots: ["/srv/repos"] },
        { address: "c.example.ts.net" },
        { key: "" },
      ]),
    )

    expect(broker.importBoxesFile(file)).toBe(3)

    const a = db.getBox("ssh-a")
    expect(a?.name).toBe("Alpha")
    expect(a?.transport).toBe("ssh")
    expect(a?.address).toBe("a.example.ts.net")
    expect(a?.tags).toEqual(["gpu"])

    const b = db.getBox("ssh-b")
    expect(b?.transport).toBe("ssh")
    expect(b?.address).toBe("b.example.ts.net")
    expect(b?.scan_roots).toEqual(["/srv/repos"])

    const c = db.getBox("c.example.ts.net")
    expect(c?.transport).toBe("ssh")
    expect(c?.address).toBe("c.example.ts.net")

    rmSync(dir, { recursive: true, force: true })
  })

  test("start imports boxesFile automatically", () => {
    const dir = mkdtempSync(path.join(tmpdir(), "poller-boxes-start-"))
    const file = path.join(dir, "boxes.json")
    writeFileSync(file, JSON.stringify([{ key: "ssh-boot", address: "boot.example.ts.net" }]))

    const db = openDb()
    const fake = makeTransport()
    const broker = createBroker({ db, transport: fake.transport, poll: false, boxesFile: file })
    broker.start()
    broker.start() // idempotent

    expect(db.getBox("ssh-boot")?.transport).toBe("ssh")
    expect(db.getBox("ssh-boot")?.address).toBe("boot.example.ts.net")
    broker.stop()
    rmSync(dir, { recursive: true, force: true })
  })
})

describe("fair waiting queue", () => {
  async function queueBroker() {
    const context = makeBroker()
    await context.broker.refresh({ repos: true })
    return context
  }

  function holdOnlyBox(broker: ReturnType<typeof createBroker>, session: string, title = "holder") {
    const held = broker.pick({ title, caller_session: session })
    expect(held.ok).toBe(true)
    expect(held.task).not.toBeNull()
    return held.task!.id
  }

  async function freeTask(broker: ReturnType<typeof createBroker>, taskId: string): Promise<void> {
    const released = broker.release(taskId, { status: "done" })
    expect(released).not.toBeNull()
    await broker.cleanupTask?.(released!.box_key, released!.id)
  }

  test("a queued pick is granted when a release frees the box", async () => {
    const { broker } = await queueBroker()
    const heldId = holdOnlyBox(broker, "ses_hold")

    const waiting = broker.pickOrWait({
      title: "waiting work",
      caller_session: "ses_b",
      queue: true,
      queue_wait_ms: 60_000,
    })

    // The waiter is visible in one owner view while it waits.
    const queued = broker.listWaitQueue()
    expect(queued).toHaveLength(1)
    expect(queued[0].title).toBe("waiting work")
    expect(queued[0].session_id).toBe("ses_b")
    expect(queued[0].position).toBe(1)
    const snapshot = broker.getSnapshot()
    expect(snapshot.wait_queue?.map((entry) => entry.title)).toEqual(["waiting work"])
    expect(snapshot.reserved_free_boxes).toBe(1)

    await freeTask(broker, heldId)
    const result = await waiting
    expect(result.ok).toBe(true)
    expect(result.task?.title).toBe("waiting work")
    expect(result.queued_wait_ms).toBeGreaterThanOrEqual(0)
    expect(broker.listWaitQueue()).toHaveLength(0)
  })

  test("grants rotate fairly across sessions: A1, A2, B1 -> A1, B1, A2", async () => {
    const { broker } = await queueBroker()
    const heldId = holdOnlyBox(broker, "ses_hold")

    const waits = [
      ["ses_a", "A1"],
      ["ses_a", "A2"],
      ["ses_b", "B1"],
    ].map(([session, title]) =>
      broker.pickOrWait({ title, caller_session: session, queue: true, queue_wait_ms: 60_000 }),
    )

    await freeTask(broker, heldId)
    const first = await waits[0]
    expect(first.ok).toBe(true)
    const grantOrder: string[] = [first.task!.title]

    await freeTask(broker, first.task!.id)
    const second = await waits[2]
    expect(second.ok).toBe(true)
    grantOrder.push(second.task!.title)

    await freeTask(broker, second.task!.id)
    const third = await waits[1]
    expect(third.ok).toBe(true)
    grantOrder.push(third.task!.title)

    expect(grantOrder).toEqual(["A1", "B1", "A2"])
    expect(broker.listWaitQueue()).toHaveLength(0)
  })

  test("a long waiter does not block a short waiter behind it", async () => {
    const { broker } = await queueBroker()
    const heldId = holdOnlyBox(broker, "ses_hold")

    const longWait = broker.pickOrWait({
      title: "hunt the bug",
      kind: "hunt",
      caller_session: "ses_long",
      queue: true,
      queue_wait_ms: 60_000,
    })
    const shortWait = broker.pickOrWait({
      title: "quick test",
      kind: "test",
      caller_session: "ses_short",
      queue: true,
      queue_wait_ms: 60_000,
    })

    await freeTask(broker, heldId)
    const short = await shortWait
    expect(short.ok).toBe(true)
    expect(short.task?.title).toBe("quick test")

    // The long hunt is still waiting: the last free box is reserved for short work.
    const rest = broker.listWaitQueue()
    expect(rest.map((entry) => entry.title)).toEqual(["hunt the bug"])
    expect(rest[0].is_long).toBe(true)

    broker.stop()
    const cancelled = await longWait
    expect(cancelled.ok).toBe(false)
    expect(cancelled.reason).toBe("broker stopped")
  })

  test("a waiter times out cleanly against the broker clock", async () => {
    let ms = 5_000_000
    const db = openDb()
    const fake = makeTransport()
    const broker = createBroker({
      db,
      transport: fake.transport,
      poll: false,
      now: () => ms,
      sleep: async (advance: number) => {
        ms += advance
      },
    })
    await broker.refresh({ repos: true })
    holdOnlyBox(broker, "ses_hold")

    const waiting = broker.pickOrWait({
      title: "will expire",
      caller_session: "ses_wait",
      queue: true,
      queue_wait_ms: 10_000,
    })
    expect(broker.listWaitQueue()[0].deadline_ms).toBe(5_010_000)

    ms += 10_000
    broker.drainWaitQueue()
    const result = await waiting
    expect(result.ok).toBe(false)
    expect(result.reason).toBe("queue wait timed out after 10000ms")
    expect(broker.listWaitQueue()).toHaveLength(0)
  })

  test("aborting the caller removes its waiter at once and frees its place (#240)", async () => {
    const { broker } = await queueBroker()
    const heldId = holdOnlyBox(broker, "ses_hold")

    const controller = new AbortController()
    let waitId = ""
    const aborted = broker.pickOrWait(
      { title: "cancelled job", caller_session: "ses_gone", queue: true, queue_wait_ms: 600_000 },
      { signal: controller.signal, onEnqueue: (id) => (waitId = id) },
    )
    const behind = broker.pickOrWait({ title: "next", caller_session: "ses_next", queue: true, queue_wait_ms: 600_000 })
    expect(broker.listWaitQueue().map((entry) => entry.id)[0]).toBe(waitId)

    controller.abort()
    const result = await aborted
    expect(result.ok).toBe(false)
    expect(result.reason).toBe("queue wait aborted")
    expect(result.wait_id).toBe(waitId)
    expect(broker.listWaitQueue().map((entry) => entry.title)).toEqual(["next"])

    await freeTask(broker, heldId)
    expect((await behind).task?.title).toBe("next")
  })

  test("an already-aborted caller never claims a box", async () => {
    const { broker } = await queueBroker()
    const controller = new AbortController()
    controller.abort()
    const result = await broker.pickOrWait({ title: "too late", queue: true }, { signal: controller.signal })
    expect(result.ok).toBe(false)
    expect(broker.getSnapshot().boxes.flatMap((box) => box.active_tasks)).toHaveLength(0)
  })

  test("cancelWait withdraws by id, claim_key or session, and session ends withdraw too", async () => {
    const { broker } = await queueBroker()
    const heldId = holdOnlyBox(broker, "ses_hold")
    const wait = (title: string, session: string, claimKey?: string) =>
      broker.pickOrWait({
        title,
        caller_session: session,
        queue: true,
        queue_wait_ms: 600_000,
        ...(claimKey ? { claim_key: claimKey } : {}),
      })
    const a = wait("a", "ses_a")
    const b = wait("b", "ses_b", "ck-b")
    const c1 = wait("c1", "ses_c")
    const c2 = wait("c2", "ses_c")
    const d = wait("d", "ses_d")
    const idOf = (title: string) => broker.listWaitQueue().find((entry) => entry.title === title)!.id

    expect(broker.cancelWait({ id: idOf("a") }).map((entry) => entry.title)).toEqual(["a"])
    expect(broker.cancelWait({ claim_key: "ck-b" }).map((entry) => entry.title)).toEqual(["b"])
    expect(broker.cancelWait({ session_id: "ses_c" }).map((entry) => entry.title)).toEqual(["c1", "c2"])
    expect(broker.cancelWait({ id: "wait_missing" })).toEqual([])
    expect(broker.cancelWait({})).toEqual([])
    for (const settled of await Promise.all([a, b, c1, c2])) {
      expect(settled.ok).toBe(false)
      expect(settled.reason).toBe("queue wait withdrawn")
    }

    expect(broker.handleSessionEvent?.("deleted", "ses_d")).toBe(1)
    expect((await d).reason).toBe("queue wait withdrawn: session deleted")
    expect(broker.listWaitQueue()).toHaveLength(0)
    await freeTask(broker, heldId)
  })

})

describe("one owner view", () => {
  test("boxes.list carries connection, status, load, free RAM and claims", async () => {
    const db = openDb()
    const base = makeTransport()
    const transport: BoxTransportRunner = {
      ...base.transport,
      async getSessionTitle(sessionId: string) {
        return sessionId === "ses_owner" ? "Fix the fleet" : null
      },
    }
    const broker = createBroker({ db, transport, poll: false })
    await broker.refresh({ repos: true })

    const before = broker.getSnapshot()
    expect(before.reserved_free_boxes).toBe(1)
    expect(before.free_workers).toBe(1)
    expect(before.wait_queue).toEqual([])

    // The reserve is waived here so this isolates the owner view from reserved capacity.
    const picked = broker.pick({
      title: "owner view",
      caller_session: "ses_owner",
      kind: "hunt",
      reserved_free_boxes: 0,
    })
    expect(picked.ok).toBe(true)

    const snapshot = await broker.snapshotWithTitles()
    const mac = snapshot.boxes.find((box) => box.key === "mac")!
    expect(mac.connection).not.toBeNull()
    expect(mac.status).toBe("online")
    expect(mac.load).toBe(1.2)
    expect(mac.free_ram_mb).toBe(25769803776 / (1024 * 1024))
    expect(mac.needs_clean).toBe(false)
    expect(mac.claims).toHaveLength(1)

    const claim = mac.claims![0]
    expect(claim.task_id).toBe(picked.task!.id)
    expect(claim.title).toBe("owner view")
    expect(claim.kind).toBe("hunt")
    expect(claim.is_long).toBe(true)
    expect(claim.mode).toBe("exclusive")
    expect(claim.status).toBe("claimed")
    expect(claim.owner_session).toBe("ses_owner")
    expect(claim.owner_session_title).toBe("Fix the fleet")
    expect(claim.idle_sec).toBeGreaterThanOrEqual(0)
    expect(claim.hung).toBe(false)
    expect(claim.hung_reason).toBeNull()
  })
})

async function flushMicrotasks(): Promise<void> {
  for (let i = 0; i < 8; i++) await Promise.resolve()
}

describe("poller liveness", () => {
  test("evicts a Tier A probe stuck past POLL_STALL_AFTER_MS and a fresh probe advances the poll timestamp", async () => {
    let clock = 1_000_000
    const db = openDb()
    const parked: Array<(output: string) => void> = []
    const signals: AbortSignal[] = []
    let tierACalls = 0
    const transport: BoxTransportRunner = {
      async getServerInfo() {
        return null
      },
      async listPairedMachines() {
        return []
      },
      async runOnBox(_box, script, opts) {
        if (script.includes("emit_repo")) return ""
        tierACalls += 1
        if (opts?.signal) signals.push(opts.signal)
        return new Promise<string>((resolve) => parked.push(resolve))
      },
    }
    const broker = createBroker({ db, transport, poll: false, now: () => clock })

    const stuck = broker.refresh({ repos: false })
    await flushMicrotasks()
    expect(tierACalls).toBe(1)
    expect(broker.snapshot().last_poll_at_ms).toBeNull()

    clock += POLL_STALL_AFTER_MS + 1_000
    const second = broker.refresh({ repos: false })
    await flushMicrotasks()

    // The stuck probe was aborted and a fresh one started for the same box.
    expect(tierACalls).toBe(2)
    expect(signals[0].aborted).toBe(true)
    expect(signals[1].aborted).toBe(false)
    expect(db.getBox("local")?.last_error).toBe("Tier A probe stalled (>45s); evicted")

    // The fresh probe lands: the poll timestamp advances instead of freezing.
    parked[1](tierAOutput("local"))
    await second
    const snapshot = broker.snapshot()
    expect(snapshot.last_poll_at_ms).toBe(clock)
    expect(snapshot.poll_age_ms).toBe(0)
    expect(snapshot.poll_stalled).toBe(false)

    // The evicted probe resolving late must not clobber anything.
    parked[0](tierAOutput("local"))
    await flushMicrotasks()
    expect((stuck as Promise<unknown>).catch).toBeDefined()
  })

  test("snapshot reports a stopped or stalled poller and a healthy one", async () => {
    let clock = 5_000_000
    const db = openDb()
    const base = makeTransport()
    const broker = createBroker({
      db,
      transport: base.transport,
      poll: true,
      now: () => clock,
      boxesFile: "/nonexistent/boxes.json",
    })

    broker.start()
    await broker.refresh({ repos: false })
    await flushMicrotasks()
    let snapshot = broker.snapshot()
    expect(snapshot.polling).toBe(true)
    expect(snapshot.poll_stalled).toBe(false)
    expect(snapshot.poll_stall_reason).toBeNull()
    expect(snapshot.last_poll_at_ms).toBe(clock)
    expect(snapshot.poll_age_ms).toBe(0)

    // Three missed ticks with a live timer is a stall, not health.
    clock += POLL_STALL_AFTER_MS + 1_000
    snapshot = broker.snapshot()
    expect(snapshot.polling).toBe(true)
    expect(snapshot.poll_stalled).toBe(true)
    expect(snapshot.poll_stall_reason).toContain("s ago")
    expect(snapshot.poll_age_ms).toBe(POLL_STALL_AFTER_MS + 1_000)

    broker.stop()
    snapshot = broker.snapshot()
    expect(snapshot.polling).toBe(false)
    expect(snapshot.poll_stalled).toBe(true)
    expect(snapshot.poll_stall_reason).toBe("poll timer stopped")

    // Restarting and landing a poll clears the stall.
    clock += 1_000
    broker.start()
    await broker.refresh({ repos: false })
    snapshot = broker.snapshot()
    expect(snapshot.polling).toBe(true)
    expect(snapshot.poll_stalled).toBe(false)
    expect(snapshot.last_poll_at_ms).toBe(clock)
    broker.stop()
  })

  test("a shared broker proxy follows a reload swap and revives a disposed entry", async () => {
    const dir = mkdtempSync(path.join(tmpdir(), "poller-live-"))
    const dbPath = path.join(dir, "fleet.db")
    const opts: PluginOptions = { dbPath, poll: true, boxesFile: path.join(dir, "missing-boxes.json") }
    const holder = getSharedBroker(opts)
    const registry = __sharedBrokerRegistryForTests()
    const key = path.resolve(dbPath)
    const entry = registry.get(key)!
    expect(entry).toBeDefined()

    // A hot reload swaps in a new generation and stops the old broker; the old
    // handle must still reach the live one.
    const swapped = createBroker({ ...opts, poll: false })
    registry.set(key, { broker: swapped, refs: entry.refs })
    entry.broker.stop()

    expect(holder.broker.db).toBe(swapped.db)
    expect(holder.broker.snapshot().boxes.some((box) => box.key === "local")).toBe(true)
    expect(holder.broker.getSnapshot()).toBeDefined()

    // The newer generation disposes (registry entry gone) while this Location
    // is still alive: the next call must revive a fresh broker, not stay dead.
    registry.delete(key)
    swapped.db.close()
    const revived = holder.broker.snapshot()
    expect(revived.polling).toBe(true)
    expect(revived.poll_stalled).toBe(false)
    expect(registry.get(key)).toBeDefined()
    expect(registry.get(key)!.broker.db).not.toBe(swapped.db)

    holder.releaseRef()
    expect(registry.get(key)).toBeUndefined()
    rmSync(dir, { recursive: true, force: true })
  })
})

describe("box sizes", () => {
  interface SizeSpec {
    cores: number
    ramGiB: number
  }

  function sizedTierA(spec: SizeSpec, key: string): string {
    return [
      "os=Linux",
      "arch=x86_64",
      "cores=" + spec.cores,
      "load1=0.4",
      "load5=0.3",
      "load15=0.2",
      "cpu_active=200",
      "cpu_total=2000",
      "mem_total=" + Math.round(spec.ramGiB * 1024 * 1024 * 1024),
      "mem_avail=" + Math.round(spec.ramGiB * 1024 * 1024 * 1024 * 0.7),
      "mem_used=" + Math.round(spec.ramGiB * 1024 * 1024 * 1024 * 0.3),
      "psi_some=0.1",
      "psi_full=0.0",
      "boot_id=boot-" + key,
      "machine_uid=uid-" + key,
      "disk_total=400000000000",
      "disk_free=250000000000",
      "ext_claims=0",
    ].join("\n")
  }

  async function sizedBroker(sizes: Record<string, SizeSpec>) {
    const db = openDb()
    const transport: BoxTransportRunner = {
      async getServerInfo() {
        return { hostname: "fleet-host" }
      },
      async listPairedMachines() {
        return []
      },
      async runOnBox(box, script) {
        if (script.includes("emit_repo")) return ""
        return sizedTierA(sizes[box.key] ?? { cores: 8, ramGiB: 16 }, box.key)
      },
    }
    const broker = createBroker({ db, transport, poll: false })
    for (const key of Object.keys(sizes)) {
      broker.register({ key, name: key, transport: "ssh", address: key + ".example.ts.net" })
    }
    await broker.refresh({ repos: false })
    return { broker, db }
  }

  async function freeTask(broker: ReturnType<typeof createBroker>, taskId: string): Promise<void> {
    const released = broker.release(taskId, { status: "done" })
    expect(released).not.toBeNull()
    await broker.cleanupTask?.(released!.box_key, released!.id)
  }

  test("snapshot reports each box's size and free workers per size", async () => {
    const { broker } = await sizedBroker({
      small1: { cores: 4, ramGiB: 8 },
      large1: { cores: 8, ramGiB: 16 },
    })

    const snapshot = broker.getSnapshot()
    const byKey = Object.fromEntries(snapshot.boxes.map((box) => [box.key, box]))
    expect(byKey.small1.size).toBe("small")
    expect(byKey.large1.size).toBe("large")
    // The master is probed too (never selectable, but still reported with its size).
    expect(byKey.local.size).toBe("large")
    expect(snapshot.free_workers_by_size).toEqual({ small: 1, large: 1 })
    expect(snapshot.free_workers).toBe(2)
  })

  test("freeing a large box grants waiting large work before waiting small work", async () => {
    const { broker } = await sizedBroker({
      s1: { cores: 4, ramGiB: 8 },
      l1: { cores: 8, ramGiB: 16 },
    })

    const heldSmall = broker.pick({ title: "hold small", caller_session: "ses_hold_small", box: "s1" })
    const heldLarge = broker.pick({ title: "hold large", caller_session: "ses_hold_large", box: "l1" })
    expect(heldSmall.ok).toBe(true)
    expect(heldLarge.ok).toBe(true)

    const largeWait = broker.pickOrWait({
      title: "large waiter",
      size: "large",
      caller_session: "ses_large",
      queue: true,
      queue_wait_ms: 60_000,
    })
    const smallWait = broker.pickOrWait({
      title: "small waiter",
      caller_session: "ses_small",
      queue: true,
      queue_wait_ms: 60_000,
    })

    // Large requests are listed (and tried) before small ones.
    expect(broker.listWaitQueue().map((entry) => [entry.title, entry.size])).toEqual([
      ["large waiter", "large"],
      ["small waiter", "small"],
    ])

    await freeTask(broker, heldLarge.task!.id)

    const largeGrant = await largeWait
    expect(largeGrant.ok).toBe(true)
    expect(largeGrant.box).toBe("l1")

    // The small waiter could not steal the freed large box.
    expect(broker.listWaitQueue().map((entry) => entry.title)).toEqual(["small waiter"])

    broker.stop()
    const smallGrant = await smallWait
    expect(smallGrant.ok).toBe(false)
    expect(smallGrant.reason).toBe("broker stopped")
  })

  test("a recent small grant never penalizes a session's large fairness", async () => {
    const { broker } = await sizedBroker({
      s1: { cores: 4, ramGiB: 8 },
      l1: { cores: 8, ramGiB: 16 },
      l2: { cores: 8, ramGiB: 16 },
    })

    // ses_b gets an early large grant, then ses_a a small one: per-size
    // fairness must ignore ses_a's small grant when both queue for large.
    const heldL1 = broker.pick({ title: "hold l1", caller_session: "ses_b", box: "l1" })
    const heldS1 = broker.pick({ title: "hold s1", caller_session: "ses_a", box: "s1" })
    const heldL2 = broker.pick({ title: "hold l2", caller_session: "ses_c", box: "l2" })
    expect(heldL1.ok).toBe(true)
    expect(heldS1.ok).toBe(true)
    expect(heldL2.ok).toBe(true)

    const aWait = broker.pickOrWait({
      title: "a large",
      size: "large",
      caller_session: "ses_a",
      queue: true,
      queue_wait_ms: 60_000,
    })
    const bWait = broker.pickOrWait({
      title: "b large",
      size: "large",
      caller_session: "ses_b",
      queue: true,
      queue_wait_ms: 60_000,
    })

    expect(broker.listWaitQueue().map((entry) => entry.title)).toEqual(["a large", "b large"])

    await freeTask(broker, heldL2.task!.id)
    const granted = await aWait
    expect(granted.ok).toBe(true)
    expect(granted.box).toBe("l2")

    broker.stop()
    const skipped = await bWait
    expect(skipped.ok).toBe(false)
    expect(skipped.reason).toBe("broker stopped")
  })

  test("a small request gets a free small box at once while a large request waits (#240)", async () => {
    const { broker } = await sizedBroker({
      s1: { cores: 4, ramGiB: 8 },
      s2: { cores: 4, ramGiB: 8 },
      l1: { cores: 8, ramGiB: 16 },
    })
    const heldLarge = broker.pick({ title: "hold large", size: "large", caller_session: "ses_hold" })
    expect(heldLarge.box).toBe("l1")

    const largeWait = broker.pickOrWait({
      title: "large waiter",
      size: "large",
      caller_session: "ses_large",
      queue: true,
      queue_wait_ms: 60_000,
    })
    expect(broker.listWaitQueue().map((entry) => entry.title)).toEqual(["large waiter"])

    // Queued or not, a small request with a free small box never waits behind the large one.
    const small = await broker.pickOrWait({ title: "small now", caller_session: "ses_small", queue: true, queue_wait_ms: 60_000 })
    expect(small.ok).toBe(true)
    expect(small.box).toMatch(/^s[12]$/)

    // A small waiter queued while both small boxes were busy is granted as soon as one frees.
    const other = broker.pick({ title: "small two", caller_session: "ses_small2" })
    expect(other.ok).toBe(true)
    const smallWait = broker.pickOrWait({ title: "small waiter", caller_session: "ses_small3", queue: true, queue_wait_ms: 60_000 })
    expect(broker.listWaitQueue().map((entry) => entry.title)).toEqual(["large waiter", "small waiter"])
    await freeTask(broker, small.task!.id)
    const granted = await smallWait
    expect(granted.ok).toBe(true)
    expect(granted.box).toBe(small.box)
    expect(broker.listWaitQueue().map((entry) => entry.title)).toEqual(["large waiter"])

    broker.stop()
    expect((await largeWait).ok).toBe(false)
  })

  test("a queued pick pinned to a busy box shows its pin and why it waits", async () => {
    const { broker } = await sizedBroker({
      s1: { cores: 4, ramGiB: 8 },
      s2: { cores: 4, ramGiB: 8 },
    })
    expect(broker.pick({ title: "holder", box: "s1" }).ok).toBe(true)
    const pinned = broker.pickOrWait({ title: "pinned", box: "s1", claim_key: "ck-1", queue: true, queue_wait_ms: 60_000 })
    const [entry] = broker.listWaitQueue()
    expect(entry.box).toBe("s1")
    expect(entry.claim_key).toBe("ck-1")
    expect(entry.blocked_reason).toContain("s1 (box already has an active exclusive task)")
    // s2 is free, but the pin means this waiter is not stuck behind anyone.
    expect(broker.getSnapshot().free_workers_by_size).toEqual({ small: 1, large: 0 })
    broker.stop()
    expect((await pinned).ok).toBe(false)
  })

})

describe("pinned hardware fail-fast", () => {
  interface SizeSpec {
    cores: number
    ramGiB: number
  }

  function sizedTierA(spec: SizeSpec, key: string): string {
    const bytes = Math.round(spec.ramGiB * 1024 * 1024 * 1024)
    return [
      "os=Linux",
      "arch=x86_64",
      "cores=" + spec.cores,
      "load1=0.4",
      "load5=0.3",
      "load15=0.2",
      "cpu_active=200",
      "cpu_total=2000",
      "mem_total=" + bytes,
      "mem_avail=" + Math.round(bytes * 0.7),
      "mem_used=" + Math.round(bytes * 0.3),
      "psi_some=0.1",
      "psi_full=0.0",
      "boot_id=boot-" + key,
      "machine_uid=uid-" + key,
      "disk_total=400000000000",
      "disk_free=250000000000",
      "ext_claims=0",
    ].join("\n")
  }

  async function mismatchBroker(sizes: Record<string, SizeSpec>) {
    const db = openDb()
    const transport: BoxTransportRunner = {
      async getServerInfo() {
        return { hostname: "fleet-host" }
      },
      async listPairedMachines() {
        return []
      },
      async runOnBox(box, script) {
        if (script.includes("emit_repo")) return ""
        return sizedTierA(sizes[box.key] ?? { cores: 8, ramGiB: 16 }, box.key)
      },
    }
    const broker = createBroker({ db, transport, poll: false })
    for (const key of Object.keys(sizes)) {
      broker.register({ key, name: key, transport: "ssh", address: key + ".example.ts.net" })
    }
    await broker.refresh({ repos: false })
    return { broker, db }
  }

  const fleet = () =>
    mismatchBroker({
      "worker-1": { cores: 4, ramGiB: 8 },
      "worker-large": { cores: 8, ramGiB: 16 },
    })

  test("a large request pinned to a small box fails fast with its real hardware", async () => {
    const { broker } = await fleet()

    const result = broker.pick({ box: "worker-1", est_cores: 8, est_ram_mb: 12000 })

    expect(result.ok).toBe(false)
    expect(result.unsatisfiable).toBe(true)
    expect(result.reason).toContain("worker-1 is small")
    expect(result.reason).toContain("4 cores")
    expect(result.reason).toContain("large")
    expect(result.reason).toContain("est_cores 8")
    expect(result.reason).toContain("est_ram_mb 12000")
    // The pinned reason is the whole answer, not buried behind every box.
    expect(result.reason).not.toContain("not pinned box")
    expect(broker.listWaitQueue()).toHaveLength(0)
    broker.stop()
  })

  test("a queued pinned mismatch resolves immediately without enqueueing", async () => {
    const { broker } = await fleet()

    const waiting = broker.pickOrWait({
      box: "worker-1",
      est_cores: 8,
      est_ram_mb: 12000,
      queue: true,
      queue_wait_ms: 600_000,
    })

    // Not a waiter: the hardware can never change, so it must not hold a slot.
    expect(broker.listWaitQueue()).toHaveLength(0)
    const result = await waiting
    expect(result.ok).toBe(false)
    expect(result.unsatisfiable).toBe(true)
    expect(result.reason).toContain("worker-1 is small")
    expect(result.reason).not.toContain("not pinned box")
    expect(broker.listWaitQueue()).toHaveLength(0)
    broker.stop()
  })

  test("a large box still fails fast when est_cores exceeds its actual cores", async () => {
    const { broker } = await fleet()

    const result = broker.pick({ box: "worker-large", est_cores: 16 })

    expect(result.ok).toBe(false)
    expect(result.unsatisfiable).toBe(true)
    expect(result.reason).toContain("worker-large is large")
    expect(result.reason).toContain("8 cores")
    expect(result.reason).toContain("16 GB")
    expect(result.reason).toContain("est_cores 16")
    broker.stop()
  })

  test("a busy pinned box is transient and still queues", async () => {
    const { broker } = await fleet()

    const held = broker.pick({ title: "hold worker-1", box: "worker-1" })
    expect(held.ok).toBe(true)

    const waiting = broker.pickOrWait({
      title: "wait for worker-1",
      box: "worker-1",
      queue: true,
      queue_wait_ms: 600_000,
    })
    expect(broker.listWaitQueue().map((entry) => entry.title)).toEqual(["wait for worker-1"])

    broker.stop()
    const result = await waiting
    expect(result.ok).toBe(false)
    expect(result.unsatisfiable).not.toBe(true)
    expect(result.reason).toBe("broker stopped")
  })
})

describe("sizing visibility", () => {
  const GIB = 1024 * 1024 * 1024

  function makeSizingEnv(existingDb?: FleetDb) {
    let clock = 1_800_000_000_000
    const db = existingDb ?? openDb()
    const shells = new Map<string, ShellStatusInfo>()
    let shellSeq = 0
    const specs: Record<string, { cores: number; ramGiB: number }> = {
      "worker-small": { cores: 4, ramGiB: 8 },
      "worker-large": { cores: 8, ramGiB: 16 },
    }
    const transport: BoxTransportRunner = {
      async getServerInfo() {
        return { hostname: "fleet-host" }
      },
      async listPairedMachines() {
        return Object.keys(specs).map((id) => ({
          id,
          status: { type: "online" as const, os: "Linux", arch: "x86_64" },
        }))
      },
      async runOnBox(box, script) {
        if (script.includes("emit_repo")) return ""
        if (script.includes("ALIVE=")) return "ALIVE=0\n"
        const spec = specs[box.key] ?? { cores: 8, ramGiB: 16 }
        const bytes = spec.ramGiB * GIB
        return [
          "os=Linux",
          "arch=x86_64",
          "cores=" + spec.cores,
          "load1=0.2",
          "load5=0.2",
          "load15=0.1",
          "cpu_active=100",
          "cpu_total=2000",
          "mem_total=" + bytes,
          "mem_avail=" + Math.round(bytes * 0.75),
          "mem_used=" + Math.round(bytes * 0.25),
          "boot_id=boot-" + box.key,
          "machine_uid=uid-" + box.key,
          "disk_total=400000000000",
          "disk_free=250000000000",
          "ext_claims=0",
        ].join("\n")
      },
      async startShell() {
        const id = "sh_" + ++shellSeq
        shells.set(id, { status: "running", exitCode: null })
        return { id }
      },
      async getShell(id) {
        return shells.get(id) ?? { status: "missing", exitCode: null }
      },
    }
    const broker = createBroker({
      db,
      transport,
      poll: false,
      now: () => clock,
      sleep: async () => {},
    })
    return {
      db,
      broker,
      shells,
      now: () => clock,
      setNow: (ms: number) => {
        clock = ms
      },
      advance: (ms: number) => {
        clock += ms
      },
    }
  }

  test("tracks lease_kind, grace_remaining_sec, and trailing idle across pick, mid-shell release, grace reap, and run", async () => {
    expect(DEFAULT_GRACE_SEC).toBe(900)
    const env = makeSizingEnv()
    await env.broker.refresh({ repos: false })

    // 1) Manual pick: starts idle in grace with default 900s window.
    const picked = env.broker.pick({ title: "multi-step", box: "worker-small", caller_session: "ses_a" })
    expect(picked.ok).toBe(true)
    const pickId = picked.task!.id

    env.advance(10_000)
    let snap = env.broker.getSnapshot(0)
    let claim = snap.boxes.find((b) => b.key === "worker-small")!.claims![0]
    expect(claim.lease_kind).toBe("pick")
    expect(claim.has_run_shell).toBe(false)
    expect(claim.claimed_sec).toBe(10)
    expect(claim.idle_sec).toBe(10)
    expect(claim.grace_remaining_sec).toBe(890)
    expect(snap.stats?.by_size.small.claims.active_idle_sec_total).toBe(10)

    // While a tracked shell runs, grace countdown pauses and stats report 0 active idle.
    env.broker.handleShellEvent("created", { id: "sh_manual_1", cwd: "worker-small:~", sessionID: "ses_a" })
    env.advance(30_000)
    snap = env.broker.getSnapshot(0)
    claim = snap.boxes.find((b) => b.key === "worker-small")!.claims![0]
    expect(claim.has_run_shell).toBe(true)
    expect(claim.grace_remaining_sec).toBeNull()
    expect(snap.stats?.by_size.small.claims.active_idle_sec_total).toBe(0)
    expect(snap.stats?.by_size.small.claims.active_idle_sec_max).toBeNull()

    // Shell exits: grace restarts; leaving it un-released gets reaped as done with 900s trailing idle.
    env.broker.handleShellEvent("exited", { id: "sh_manual_1", exitCode: 0, status: "exited" })
    env.advance(100_000)
    snap = env.broker.getSnapshot(0)
    claim = snap.boxes.find((b) => b.key === "worker-small")!.claims![0]
    expect(claim.grace_remaining_sec).toBe(800)
    expect(snap.stats?.by_size.small.claims.active_idle_sec_total).toBe(100)

    env.advance(800_000)
    await env.broker.refresh({ repos: false })
    await env.broker.reapTasks()
    expect(env.db.getTask(pickId)?.status).toBe("done")

    snap = env.broker.getSnapshot(0)
    expect(snap.stats?.by_size.small.claims.ended).toBe(1)
    expect(snap.stats?.by_size.small.claims.pick_count).toBe(1)
    expect(snap.stats?.by_size.small.claims.grace_ended_count).toBe(1)
    expect(snap.stats?.by_size.small.claims.claimed_sec_total).toBe(940)
    expect(snap.stats?.by_size.small.claims.idle_tail_sec_total).toBe(900)

    // 2) Releasing a manual pick while a tracked shell is still running records 0 trailing idle.
    const mid = env.broker.pick({ title: "mid-shell", box: "worker-small", caller_session: "ses_b" })
    expect(mid.ok).toBe(true)
    env.broker.handleShellEvent("created", { id: "sh_manual_2", cwd: "worker-small:~", sessionID: "ses_b" })
    env.advance(45_000)
    env.broker.release(mid.task!.id, { status: "cancelled" })
    await env.broker.cleanupTask?.("worker-small", mid.task!.id)
    env.broker.handleShellEvent("exited", { id: "sh_manual_2", exitCode: 1, status: "killed" })

    snap = env.broker.getSnapshot(0)
    expect(snap.stats?.by_size.small.claims.pick_count).toBe(2)
    expect(snap.stats?.by_size.small.claims.idle_tail_sec_total).toBe(900)
    expect(snap.stats?.by_size.small.claims.pick_idle_tail_sec_avg).toBe(450)

    // 3) boxes.run reports lease_kind = "run", grace_remaining_sec = null, and 0 idle tail on exit.
    await env.broker.refresh({ repos: false })
    const started = await env.broker.run({ command: "echo ok", box: "worker-large", wait_ms: 0, caller_session: "ses_c" })
    expect(started.ok).toBe(true)
    env.advance(20_000)
    snap = env.broker.getSnapshot(0)
    const runClaim = snap.boxes.find((b) => b.key === "worker-large")!.claims![0]
    expect(runClaim.lease_kind).toBe("run")
    expect(runClaim.has_run_shell).toBe(true)
    expect(runClaim.grace_remaining_sec).toBeNull()
    expect(snap.stats?.by_size.large.claims.active_idle_sec_total).toBe(0)

    env.broker.handleShellEvent("exited", { id: started.shell_id!, exitCode: 0, status: "exited" })
    await env.broker.cleanupTask?.("worker-large", started.task_id!)
    snap = env.broker.getSnapshot(0)
    expect(snap.stats?.by_size.large.claims.run_count).toBe(1)
    expect(snap.stats?.by_size.large.claims.claimed_sec_total).toBe(20)
    expect(snap.stats?.by_size.large.claims.idle_tail_sec_total).toBe(0)
    expect(snap.stats?.by_size.large.claims.pick_idle_tail_sec_avg).toBeNull()
    env.broker.stop()
  })

  test("records queued wait outcomes across sizes and restarts without counting immediate picks", async () => {
    const dir = mkdtempSync(path.join(tmpdir(), "fleet-sizing-"))
    const dbPath = path.join(dir, "fleet.db")
    const db = FleetDb.open(dbPath)
    try {
      const env = makeSizingEnv(db)
      await env.broker.refresh({ repos: false })

      // Immediate pickOrWait does not enqueue or record a queue wait.
      const holdLarge = await env.broker.pickOrWait({
        title: "hold large",
        size: "large",
        caller_session: "ses_hold",
        queue: true,
      })
      expect(holdLarge.ok).toBe(true)
      expect(env.broker.getSnapshot(0).stats?.queue.count).toBe(0)

      // Queue an unpinned large waiter (granted), a pinned large waiter (timed out),
      // and an aborted large waiter (cancelled).
      const abort = new AbortController()
      const willGrant = env.broker.pickOrWait({
        title: "grant me",
        size: "large",
        caller_session: "ses_a",
        queue_wait_ms: 60_000,
      })
      const willTimeout = env.broker.pickOrWait({
        title: "pinned timeout",
        box: "worker-large",
        size: "large",
        caller_session: "ses_b",
        queue_wait_ms: 5_000,
      })
      const willAbort = env.broker.pickOrWait(
        {
          title: "abort me",
          size: "large",
          caller_session: "ses_c",
          queue_wait_ms: 60_000,
        },
        { signal: abort.signal },
      )

      env.advance(2_000)
      const whileWaiting = env.broker.getSnapshot(0)
      expect(whileWaiting.stats?.by_size.large.queue.current_count).toBe(3)
      expect(whileWaiting.stats?.by_size.large.queue.current_max_ms).toBe(2_000)
      expect(whileWaiting.stats?.by_size.small.queue.current_count).toBe(0)

      abort.abort()
      expect((await willAbort).ok).toBe(false)

      env.advance(3_000) // t = +5_000
      env.broker.drainWaitQueue()
      expect((await willTimeout).ok).toBe(false)

      env.advance(5_000) // t = +10_000
      env.broker.release(holdLarge.task!.id, { status: "done" })
      await env.broker.cleanupTask?.("worker-large", holdLarge.task!.id)
      const granted = await willGrant
      expect(granted.ok).toBe(true)
      expect(granted.queued_wait_ms).toBe(10_000)

      // One more waiter resolved by broker.stop().
      const willStop = env.broker.pickOrWait({
        title: "stop me",
        size: "large",
        caller_session: "ses_d",
        queue_wait_ms: 60_000,
      })
      env.advance(1_000)
      env.broker.stop()
      expect((await willStop).reason).toBe("broker stopped")

      // A fresh broker on the same SQLite database sees the persisted wait history.
      const restartedAt = env.now()
      const reopened = FleetDb.open(dbPath)
      try {
        const env2 = makeSizingEnv(reopened)
        env2.setNow(restartedAt)
        const snap = env2.broker.getSnapshot(0)
        expect(snap.stats?.by_size.large.queue).toEqual({
          count: 4,
          granted: 1,
          timed_out: 1,
          cancelled: 1,
          stopped: 1,
          pinned: 1,
          total_ms: 18_000,
          avg_ms: 4_500,
          p50_ms: 2_000,
          p95_ms: 10_000,
          max_ms: 10_000,
          unpinned_avg_ms: Math.round(13_000 / 3),
          unpinned_max_ms: 10_000,
          // The stopped call's ticket still has a position during reconnect grace.
          current_count: 1,
          current_max_ms: 1_000,
        })
        expect(snap.wait_queue?.[0]?.state).toBe("detached")
        expect(snap.stats?.by_size.small.queue.count).toBe(0)

        // Closing the DB before stop() must never stop a queued waiter from resolving.
        const holdSmall = env2.broker.pick({ title: "hold small", box: "worker-small" })
        expect(holdSmall.ok).toBe(true)
        const afterClose = env2.broker.pickOrWait({
          title: "closed db",
          box: "worker-small",
          queue_wait_ms: 60_000,
        })
        reopened.close()
        env2.broker.stop()
        expect((await afterClose).reason).toBe("broker stopped")
      } finally {
        try {
          reopened.close()
        } catch {}
      }
    } finally {
      try {
        db.close()
      } catch {}
      rmSync(dir, { recursive: true, force: true })
    }
  })
})

describe("remote tool activity", () => {
  interface ActivityOptions {
    parents?: Record<string, string | null>
    parentError?: Set<string>
    parentGate?: Promise<void>
    aliveGate?: Promise<void>
    onAliveProbe?: () => void
    online?: Set<string>
    shells?: Map<string, ShellStatusInfo>
  }

  async function activityFleet(options: ActivityOptions = {}) {
    let ms = 5_000_000
    const clock = {
      now: () => ms,
      sleep: async (delta: number) => {
        ms += delta
      },
      advance: (delta: number) => {
        ms += delta
      },
    }
    const online = options.online ?? new Set(["worker-1", "worker-2"])
    const shells = options.shells ?? new Map<string, ShellStatusInfo>()
    const counts = { clean: 0, alive: 0 }
    let shellSeq = 0

    const transport: BoxTransportRunner = {
      async getServerInfo() {
        return { hostname: "master-host" }
      },
      async listPairedMachines() {
        return ["worker-1", "worker-2"].map((id) => ({
          id,
          status: online.has(id)
            ? { type: "online", os: "Linux", arch: "x64", version: "2.0.0" }
            : { type: "offline", os: "Linux", arch: "x64", version: "2.0.0" },
        })) as PairedMachineInfo[]
      },
      async runOnBox(box, script) {
        if (script.includes("CLEANED=")) {
          counts.clean += 1
          return "CLEANED=1\n"
        }
        if (script.includes("ALIVE=")) {
          counts.alive += 1
          options.onAliveProbe?.()
          if (options.aliveGate) await options.aliveGate
          return "ALIVE=0\n"
        }
        if (script.includes("BUSY=")) return "BUSY=0\n"
        if (script.includes("emit_repo")) return ""
        return tierAOutput(box.key)
      },
      async getSessionParent(sessionId: string) {
        if (options.parentGate) await options.parentGate
        if (options.parentError?.has(sessionId)) throw new Error("lookup failed")
        return options.parents?.[sessionId] ?? null
      },
      async startShell() {
        const id = "sh_" + ++shellSeq
        shells.set(id, { status: "running", exitCode: null })
        return { id }
      },
      async getShell(shellId: string) {
        return shells.get(shellId) ?? { status: "missing", exitCode: null }
      },
      async readShellOutput() {
        return { output: "", cursor: 0, size: 0 }
      },
    }

    const db = openDb()
    const broker = createBroker({ db, transport, poll: false, now: clock.now, sleep: clock.sleep })
    await broker.refresh({ repos: false })

    const hooks: Record<string, (event: any) => Promise<void>> = {}
    const stopHooks = await registerToolHooks(
      {
        tool: {
          hook: async (name: string, handler: any) => {
            hooks[name] = handler
            return { dispose: async () => {} }
          },
        },
      },
      broker,
    )

    return {
      broker,
      db,
      clock,
      online,
      shells,
      counts,
      before: (event: any) => hooks["execute.before"]!(event),
      after: (event: any) => hooks["execute.after"]!(event),
      stopHooks: stopHooks!,
    }
  }

  test("holds a manual lease past grace for in-flight edit, write, and patch, then refreshes on completion", async () => {
    const f = await activityFleet()
    const p1 = f.broker.pick({ title: "w1", box: "worker-1", caller_session: "ses_owner", grace_sec: 60 })
    const p2 = f.broker.pick({ title: "w2", box: "worker-2", caller_session: "ses_owner", grace_sec: 60 })
    const t1 = p1.task!.id
    const t2 = p2.task!.id

    // edit on worker-1 runs for 10 minutes (10x grace) on an online Linux box reporting ALIVE=0.
    const editEvent = {
      tool: "edit",
      id: "call_edit",
      sessionID: "ses_owner",
      messageID: "msg_1",
      codemode: true,
      info: { name: "edit" },
      input: { path: "worker-1:/work/a.ts", oldString: "a", newString: "b" },
    }
    await f.before(editEvent)
    // write on worker-2 also runs past grace.
    const writeEvent = {
      tool: "write",
      id: "call_write",
      sessionID: "ses_owner",
      messageID: "msg_1",
      codemode: true,
      info: { name: "write" },
      input: { path: "worker-2:~/b.ts", content: "hello" },
    }
    await f.before(writeEvent)

    f.clock.advance(600_000)
    await f.broker.refresh({ repos: false })
    const mid = await f.broker.reapTasks()
    expect(mid).toEqual({ released: 0, expired: 0, hung: 0, cleaned: 0, phantom: 0 })
    expect(f.counts.alive).toBe(0)
    expect(f.db.getTask(t1)?.status).toBe("claimed")
    expect(f.db.getTask(t1)?.has_run_shell).toBe(0)
    expect(f.db.getTask(t1)?.hung_since_ms).toBeNull()
    expect(f.db.getTask(t1)?.heartbeat_at_ms).toBe(f.clock.now())
    expect(f.db.getTask(t2)?.lease_expires_at_ms).toBe(f.clock.now() + 60_000)

    f.clock.advance(30_000)
    await f.after({ ...editEvent, status: "completed", result: { content: [] } })
    await f.after({ ...writeEvent, status: "completed", result: { content: [] } })
    const endedAt = f.clock.now()
    expect(f.db.getTask(t1)?.lease_expires_at_ms).toBe(endedAt + 60_000)
    expect(f.db.getTask(t2)?.lease_expires_at_ms).toBe(endedAt + 60_000)

    // Multi-box patch (including Move to across boxes) resets and holds both leases again.
    f.clock.advance(55_000)
    const patchEvent = {
      tool: "patch",
      id: "call_patch",
      sessionID: "ses_owner",
      messageID: "msg_2",
      codemode: true,
      info: { name: "patch" },
      input: {
        patchText: [
          "*** Begin Patch",
          "*** Update File: worker-1:/work/a.ts",
          "*** Move to: worker-2:/work/a.ts",
          "@@",
          "-b",
          "+c",
          "*** End Patch",
        ].join("\n"),
      },
    }
    await f.before(patchEvent)
    f.clock.advance(180_000)
    await f.broker.refresh({ repos: false })
    expect((await f.broker.reapTasks()).expired).toBe(0)
    await f.after({ ...patchEvent, status: "completed", result: { content: [] } })

    // Alive 1s before grace ends, expired 1s after grace ends.
    f.clock.advance(59_000)
    await f.broker.refresh({ repos: false })
    expect((await f.broker.reapTasks()).expired).toBe(0)

    f.clock.advance(2_000)
    await f.broker.refresh({ repos: false })
    const done = await f.broker.reapTasks()
    expect(done.expired).toBe(2)
    expect(done.cleaned).toBe(2)
    expect(f.db.getTask(t1)?.status).toBe("expired")
    expect(f.db.getTask(t2)?.status).toBe("expired")
  })

  test("machine.copy protects both owned endpoints and leaves an unowned endpoint alone", async () => {
    const f = await activityFleet()
    const t1 = f.broker.pick({ title: "src", box: "worker-1", caller_session: "ses_owner", grace_sec: 60 }).task!.id
    const t2 = f.broker.pick({ title: "dst", box: "worker-2", caller_session: "ses_owner", grace_sec: 60 }).task!.id

    const copy = {
      tool: "machine_copy",
      info: { name: "copy", options: { namespace: "machine" } },
      id: "call_copy_both",
      sessionID: "ses_owner",
      messageID: "msg_1",
      codemode: true,
      input: { from: "worker-1:/data/big.bin", to: "worker-2:~/big.bin" },
    }
    await f.before(copy)
    f.clock.advance(1_800_000)
    await f.broker.refresh({ repos: false })
    expect(await f.broker.reapTasks()).toEqual({ released: 0, expired: 0, hung: 0, cleaned: 0, phantom: 0 })

    f.clock.advance(10_000)
    await f.after({ ...copy, status: "completed", result: { content: [] } })
    const doneAt = f.clock.now()
    expect(f.db.getTask(t1)?.heartbeat_at_ms).toBe(doneAt)
    expect(f.db.getTask(t2)?.heartbeat_at_ms).toBe(doneAt)

    // Partial ownership: worker-2 owned by a different session must expire normally.
    const g = await activityFleet()
    const own = g.broker.pick({ title: "own", box: "worker-1", caller_session: "ses_owner", grace_sec: 60 }).task!.id
    const other = g.broker.pick({ title: "other", box: "worker-2", caller_session: "ses_other", grace_sec: 60 }).task!.id
    const otherStart = g.db.getTask(other)!.heartbeat_at_ms

    await g.before({
      tool: "machine.copy",
      id: "call_partial",
      sessionID: "ses_owner",
      codemode: true,
      input: { from: "worker-1:/a.bin", to: "worker-2:/b.bin" },
    })
    g.clock.advance(120_000)
    await g.broker.refresh({ repos: false })
    expect((await g.broker.reapTasks()).expired).toBe(1)
    expect(g.db.getTask(own)?.status).toBe("claimed")
    expect(g.db.getTask(other)?.status).toBe("expired")
    expect(g.db.getTask(other)?.heartbeat_at_ms).toBe(otherStart)

    await g.after({
      tool: "machine_copy",
      info: { name: "copy", options: { namespace: "machine" } },
      id: "call_partial",
      sessionID: "ses_owner",
      codemode: true,
      input: { from: "worker-1:/a.bin", to: "worker-2:/b.bin" },
      status: "completed",
      result: { content: [] },
    })
    expect(g.db.getTask(other)?.status).toBe("expired")
    expect(g.db.getTask(other)?.heartbeat_at_ms).toBe(otherStart)
  })

  test("failure refreshes grace without setting has_run_shell or clobbering shell exit code", async () => {
    const f = await activityFleet()
    const tNoShell = f.broker.pick({ title: "idle", box: "worker-1", caller_session: "ses_owner", grace_sec: 60 }).task!.id
    const tOkShell = f.broker.pick({ title: "ok", box: "worker-2", caller_session: "ses_owner", grace_sec: 60 }).task!.id

    f.broker.handleShellEvent("created", { id: "sh_ok", sessionID: "ses_owner", cwd: "worker-2:~/work" })
    f.broker.handleShellEvent("exited", { id: "sh_ok", exitCode: 0 })

    const copy = {
      tool: "machine_copy",
      info: { name: "copy", options: { namespace: "machine" } },
      id: "call_fail",
      sessionID: "ses_owner",
      codemode: true,
      input: { from: "worker-1:/a.bin", to: "worker-2:/b.bin" },
    }
    await f.before(copy)
    // Jump past grace without an intermediate reap, then fail.
    f.clock.advance(200_000)
    await f.after({ ...copy, status: "error", error: { message: "disk full" } })
    const failedAt = f.clock.now()

    expect(f.db.getTask(tNoShell)?.heartbeat_at_ms).toBe(failedAt)
    expect(f.db.getTask(tNoShell)?.lease_expires_at_ms).toBe(failedAt + 60_000)
    expect(f.db.getTask(tNoShell)?.has_run_shell).toBe(0)
    expect(f.db.getTask(tOkShell)?.heartbeat_at_ms).toBe(failedAt)
    expect(f.db.getTask(tOkShell)?.last_exit_code).toBe(0)

    f.clock.advance(59_000)
    await f.broker.refresh({ repos: false })
    expect(await f.broker.reapTasks()).toEqual({ released: 0, expired: 0, hung: 0, cleaned: 0, phantom: 0 })

    f.clock.advance(2_000)
    await f.broker.refresh({ repos: false })
    const reaped = await f.broker.reapTasks()
    expect(reaped.expired).toBe(1)
    expect(reaped.released).toBe(1)
    expect(f.db.getTask(tNoShell)?.status).toBe("expired")
    expect(f.db.getTask(tOkShell)?.status).toBe("done")
    expect(f.db.getTask(tOkShell)?.last_exit_code).toBe(0)
  })

  test("overlapping calls keep the lease held until the last call finishes", async () => {
    const f = await activityFleet()
    const t1 = f.broker.pick({ title: "w1", box: "worker-1", caller_session: "ses_owner", grace_sec: 30 }).task!.id

    await f.broker.beginToolActivity!({ callId: "c1", sessionId: "ses_owner", boxKeys: ["worker-1"] })
    f.clock.advance(1_000)
    await f.broker.beginToolActivity!({ callId: "c2", sessionId: "ses_owner", boxKeys: ["worker-1"] })
    f.clock.advance(1_000)
    await f.broker.endToolActivity!({ callId: "c1", sessionId: "ses_owner", boxKeys: ["worker-1"] })

    f.clock.advance(120_000)
    await f.broker.refresh({ repos: false })
    expect((await f.broker.reapTasks()).expired).toBe(0)
    expect(f.db.getTask(t1)?.status).toBe("claimed")

    const live = f.broker.snapshot(0)
    expect(live.boxes.find((box) => box.key === "worker-1")?.claims[0]?.grace_remaining_sec).toBeNull()
    expect(live.stats?.claims.active_idle_sec_total).toBe(0)

    f.clock.advance(5_000)
    await f.broker.endToolActivity!({ callId: "c2", sessionId: "ses_owner", boxKeys: ["worker-1"] })
    const endAt = f.clock.now()
    // Duplicate end is idempotent and does not bump the clock again.
    f.clock.advance(20_000)
    expect(await f.broker.endToolActivity!({ callId: "c2", sessionId: "ses_owner", boxKeys: ["worker-1"] })).toEqual([])
    expect(f.db.getTask(t1)?.heartbeat_at_ms).toBe(endAt)

    f.clock.advance(11_000)
    await f.broker.refresh({ repos: false })
    expect((await f.broker.reapTasks()).expired).toBe(1)
  })

  test("enforces owner/descendant lineage, sibling leases, and ignores boxes.run and master", async () => {
    const f = await activityFleet({
      parents: {
        ses_child: "ses_owner",
        ses_grand: "ses_child",
        ses_cycle_a: "ses_cycle_b",
        ses_cycle_b: "ses_cycle_a",
        ses_other: "ses_stranger",
      },
      parentError: new Set(["ses_err"]),
    })
    const excl = f.broker.pick({ title: "excl", box: "worker-1", caller_session: "ses_owner", grace_sec: 30 }).task!.id
    const roOwn = f.broker.pick({
      title: "ro-own",
      box: "worker-1",
      mode: "readonly",
      caller_session: "ses_owner",
      grace_sec: 30,
    }).task!.id
    const roOther = f.broker.pick({
      title: "ro-other",
      box: "worker-1",
      mode: "readonly",
      caller_session: "ses_other",
      grace_sec: 30,
    }).task!.id
    const roAnon = f.broker.pick({ title: "ro-anon", box: "worker-1", mode: "readonly", grace_sec: 30 }).task!.id
    const childOwned = f.broker.pick({
      title: "child-owned",
      box: "worker-2",
      caller_session: "ses_child",
      grace_sec: 30,
    }).task!.id
    const startAt = f.clock.now()

    // Non-matching callers never touch ses_owner's leases; parent never touches child's lease.
    f.clock.advance(5_000)
    for (const bad of [undefined, "", "ses_cycle_a", "ses_err"]) {
      expect(
        await f.broker.beginToolActivity!({ callId: "bad_" + String(bad), sessionId: bad, boxKeys: ["worker-1"] }),
      ).toEqual([])
    }
    expect(
      await f.broker.beginToolActivity!({ callId: "parent_on_child", sessionId: "ses_owner", boxKeys: ["worker-2"] }),
    ).toEqual([])
    expect(
      await f.broker.beginToolActivity!({ callId: "local_only", sessionId: "ses_owner", boxKeys: ["local", "missing"] }),
    ).toEqual([])
    expect(f.db.getTask(excl)?.heartbeat_at_ms).toBe(startAt)
    expect(f.db.getTask(roAnon)?.heartbeat_at_ms).toBe(startAt)
    expect(f.db.getTask(childOwned)?.heartbeat_at_ms).toBe(startAt)

    // Grandchild holds both sibling leases of ses_owner and leaves roOther/roAnon untouched.
    const matched = await f.broker.beginToolActivity!({
      callId: "grand_1",
      sessionId: "ses_grand",
      boxKeys: ["worker-1"],
    })
    expect([...matched].sort()).toEqual([excl, roOwn].sort())

    f.clock.advance(60_000)
    await f.broker.refresh({ repos: false })
    await f.broker.reapTasks()
    expect(f.db.getTask(excl)?.status).toBe("claimed")
    expect(f.db.getTask(roOwn)?.status).toBe("claimed")
    expect(f.db.getTask(roOther)?.status).toBe("expired")
    expect(f.db.getTask(roAnon)?.status).toBe("expired")
    expect(f.db.getTask(childOwned)?.status).toBe("expired")

    // boxes.run (bound shell) is never held by remote file tool activity.
    const ran = await f.broker.run({ box: "worker-2", command: "sleep 1", caller_session: "ses_owner", wait_ms: 0 })
    expect(ran.ok).toBe(true)
    expect(
      await f.broker.beginToolActivity!({ callId: "on_run", sessionId: "ses_owner", boxKeys: ["worker-2"] }),
    ).toEqual([])
    f.broker.handleShellEvent("exited", { id: ran.shell_id!, exitCode: 0 })
    expect(f.db.getTask(ran.task_id!)?.status).toBe("done")
  })

  test("terminal safety: releasing one endpoint detaches it and never touches terminal or replacement leases", async () => {
    const f = await activityFleet()
    const t1 = f.broker.pick({ title: "w1", box: "worker-1", caller_session: "ses_owner", grace_sec: 30 }).task!.id
    const t2 = f.broker.pick({ title: "w2", box: "worker-2", caller_session: "ses_owner", grace_sec: 30 }).task!.id

    await f.broker.beginToolActivity!({
      callId: "copy_1",
      sessionId: "ses_owner",
      boxKeys: ["worker-1", "worker-2"],
    })

    // Release worker-1 mid-copy and let the same session pick a replacement on worker-1.
    f.clock.advance(5_000)
    f.broker.release(t1, { status: "cancelled", error: "stopped early" })
    await f.broker.cleanupTask!("worker-1", t1)
    const t1Snapshot = f.db.getTask(t1)!
    const replacement = f.broker.pick({ title: "w1-new", box: "worker-1", caller_session: "ses_owner", grace_sec: 30 })
      .task!
    const replacementStart = replacement.heartbeat_at_ms
    const cleanBefore = f.counts.clean

    f.clock.advance(10_000)
    const touched = await f.broker.endToolActivity!({
      callId: "copy_1",
      sessionId: "ses_owner",
      boxKeys: ["worker-1", "worker-2"],
    })
    expect(touched).toEqual([t2])
    expect(f.db.getTask(t1)).toEqual(t1Snapshot)
    expect(f.db.getTask(replacement.id)?.heartbeat_at_ms).toBe(replacementStart)
    expect(f.db.getTask(t2)?.heartbeat_at_ms).toBe(f.clock.now())
    expect(f.counts.clean).toBe(cleanBefore)
    expect(f.db.getBox("worker-1")?.needs_clean).toBe(0)

    // Single-endpoint release also prevents late end from retargeting a replacement lease.
    await f.broker.beginToolActivity!({ callId: "edit_1", sessionId: "ses_owner", boxKeys: ["worker-1"] })
    f.broker.release(replacement.id, { status: "done" })
    await f.broker.cleanupTask!("worker-1", replacement.id)
    const repSnapshot = f.db.getTask(replacement.id)!
    const rep2 = f.broker.pick({ title: "w1-new-2", box: "worker-1", caller_session: "ses_owner", grace_sec: 30 }).task!
    f.clock.advance(5_000)
    expect(
      await f.broker.endToolActivity!({ callId: "edit_1", sessionId: "ses_owner", boxKeys: ["worker-1"] }),
    ).toEqual([])
    expect(f.db.getTask(replacement.id)).toEqual(repSnapshot)
    expect(f.db.getTask(rep2.id)?.heartbeat_at_ms).toBe(rep2.heartbeat_at_ms)

    // Direct DB expiry while a call is in flight is likewise never revived.
    await f.broker.beginToolActivity!({ callId: "edit_2", sessionId: "ses_owner", boxKeys: ["worker-1"] })
    f.db.expireTask(rep2.id, f.clock.now(), "external expiry")
    const expiredSnapshot = f.db.getTask(rep2.id)!
    f.clock.advance(5_000)
    expect(
      await f.broker.endToolActivity!({ callId: "edit_2", sessionId: "ses_owner", boxKeys: ["worker-1"] }),
    ).toEqual([])
    expect(f.db.getTask(rep2.id)).toEqual(expiredSnapshot)

    // Unseen callId (e.g. after plugin reload) refreshes a live matching lease; missing callId does not hold.
    f.clock.advance(5_000)
    expect(
      await f.broker.endToolActivity!({ callId: "after_reload", sessionId: "ses_owner", boxKeys: ["worker-2"] }),
    ).toEqual([t2])
    expect(f.db.getTask(t2)?.heartbeat_at_ms).toBe(f.clock.now())

    f.clock.advance(5_000)
    expect(await f.broker.beginToolActivity!({ sessionId: "ses_owner", boxKeys: ["worker-2"] })).toEqual([t2])
    f.clock.advance(31_000)
    await f.broker.refresh({ repos: false })
    expect((await f.broker.reapTasks()).expired).toBe(1)
    expect(f.db.getTask(t2)?.status).toBe("expired")
  })

  test("handles end, release, and reap races while descendant lineage is resolving", async () => {
    // 1. End lands before lineage resolves: does not deadlock, refreshes at endedAtMs, never stays held.
    let open1!: () => void
    const f1 = await activityFleet({
      parents: { ses_child: "ses_owner" },
      parentGate: new Promise<void>((resolve) => (open1 = resolve)),
    })
    const t1 = f1.broker.pick({ title: "w1", box: "worker-1", caller_session: "ses_owner", grace_sec: 30 }).task!.id
    const begin1 = f1.broker.beginToolActivity!({ callId: "race_end", sessionId: "ses_child", boxKeys: ["worker-1"] })
    f1.clock.advance(4_000)
    await f1.broker.endToolActivity!({ callId: "race_end", sessionId: "ses_child", boxKeys: ["worker-1"] })
    const endedAt = f1.clock.now()
    f1.clock.advance(2_000)
    open1()
    await begin1
    expect(f1.db.getTask(t1)?.heartbeat_at_ms).toBe(endedAt)
    f1.clock.advance(29_000)
    await f1.broker.refresh({ repos: false })
    expect((await f1.broker.reapTasks()).expired).toBe(1)

    // 2. Release lands before lineage resolves: terminal lease and replacement stay untouched.
    let open2!: () => void
    const f2 = await activityFleet({
      parents: { ses_child: "ses_owner" },
      parentGate: new Promise<void>((resolve) => (open2 = resolve)),
    })
    const t2 = f2.broker.pick({ title: "w1", box: "worker-1", caller_session: "ses_owner", grace_sec: 30 }).task!.id
    const begin2 = f2.broker.beginToolActivity!({ callId: "race_rel", sessionId: "ses_child", boxKeys: ["worker-1"] })
    f2.clock.advance(1_000)
    f2.broker.release(t2, { status: "done" })
    await f2.broker.cleanupTask!("worker-1", t2)
    const t2Snap = f2.db.getTask(t2)!
    const rep = f2.broker.pick({ title: "rep", box: "worker-1", caller_session: "ses_owner", grace_sec: 30 }).task!
    f2.clock.advance(1_000)
    open2()
    expect(await begin2).toEqual([])
    expect(
      await f2.broker.endToolActivity!({ callId: "race_rel", sessionId: "ses_child", boxKeys: ["worker-1"] }),
    ).toEqual([])
    expect(f2.db.getTask(t2)).toEqual(t2Snap)
    expect(f2.db.getTask(rep.id)?.heartbeat_at_ms).toBe(rep.heartbeat_at_ms)

    // 3. reapTasks waits for a resolving descendant lookup instead of expiring the lease.
    let open3!: () => void
    const f3 = await activityFleet({
      parents: { ses_child: "ses_owner" },
      parentGate: new Promise<void>((resolve) => (open3 = resolve)),
    })
    const t3 = f3.broker.pick({ title: "w1", box: "worker-1", caller_session: "ses_owner", grace_sec: 30 }).task!.id
    f3.clock.advance(40_000)
    await f3.broker.refresh({ repos: false })
    const begin3 = f3.broker.beginToolActivity!({ callId: "race_reap", sessionId: "ses_child", boxKeys: ["worker-1"] })
    const reap3 = f3.broker.reapTasks()
    open3()
    await begin3
    expect((await reap3).expired).toBe(0)
    expect(f3.db.getTask(t3)?.status).toBe("claimed")
  })

  test("reapTasks re-checks after async ALIVE probe so a new tool call or release wins", async () => {
    let releaseProbe!: () => void
    let probeStarted!: () => void
    const started = new Promise<void>((resolve) => (probeStarted = resolve))
    const f = await activityFleet({
      aliveGate: new Promise<void>((resolve) => (releaseProbe = resolve)),
      onAliveProbe: () => probeStarted(),
    })
    const t1 = f.broker.pick({ title: "w1", box: "worker-1", caller_session: "ses_owner", grace_sec: 10 }).task!.id
    f.clock.advance(15_000)
    await f.broker.refresh({ repos: false })

    const reaping = f.broker.reapTasks()
    await started
    f.clock.advance(1_000)
    await f.broker.beginToolActivity!({ callId: "mid_probe", sessionId: "ses_owner", boxKeys: ["worker-1"] })
    releaseProbe()
    expect(await reaping).toEqual({ released: 0, expired: 0, hung: 0, cleaned: 0, phantom: 0 })
    expect(f.db.getTask(t1)?.status).toBe("claimed")
    expect(f.counts.clean).toBe(0)

    // Explicit release during the ALIVE probe is not double-counted or double-cleaned.
    let releaseProbe2!: () => void
    let probeStarted2!: () => void
    const started2 = new Promise<void>((resolve) => (probeStarted2 = resolve))
    const g = await activityFleet({
      aliveGate: new Promise<void>((resolve) => (releaseProbe2 = resolve)),
      onAliveProbe: () => probeStarted2(),
    })
    const t2 = g.broker.pick({ title: "w1", box: "worker-1", caller_session: "ses_owner", grace_sec: 10 }).task!.id
    g.clock.advance(15_000)
    await g.broker.refresh({ repos: false })
    const reaping2 = g.broker.reapTasks()
    await started2
    g.broker.release(t2, { status: "done" })
    await g.broker.cleanupTask!("worker-1", t2)
    const cleanAfterRelease = g.counts.clean
    releaseProbe2()
    expect((await reaping2).expired).toBe(0)
    expect(g.db.getTask(t2)?.status).toBe("done")
    expect(g.counts.clean).toBe(cleanAfterRelease)
  })

  test("clears interrupted calls without execute.after while preserving backgrounded Code Mode jobs", async () => {
    const f = await activityFleet()
    const t1 = f.broker.pick({ title: "w1", box: "worker-1", caller_session: "ses_owner", grace_sec: 30 }).task!.id
    const t2 = f.broker.pick({ title: "w2", box: "worker-2", caller_session: "ses_owner", grace_sec: 30 }).task!.id

    // Direct call interrupted (session.tool.failed, no execute.after) refreshes and stops holding.
    await f.broker.beginToolActivity!({ callId: "direct_1", sessionId: "ses_owner", boxKeys: ["worker-1"] })
    f.clock.advance(50_000)
    f.broker.handleToolEvent!("failed", { callId: "direct_1" })
    expect(f.db.getTask(t1)?.heartbeat_at_ms).toBe(f.clock.now())
    f.clock.advance(31_000)
    await f.broker.refresh({ repos: false })
    expect((await f.broker.reapTasks()).expired).toBe(2)
    expect(f.db.getTask(t1)?.status).toBe("expired")
    expect(f.db.getTask(t2)?.status).toBe("expired")

    // Re-pick both boxes to test nested + parallel + backgrounded Code Mode lifecycles.
    const a = f.broker.pick({ title: "a", box: "worker-1", caller_session: "ses_owner", grace_sec: 30 }).task!.id
    const b = f.broker.pick({ title: "b", box: "worker-2", caller_session: "ses_owner", grace_sec: 30 }).task!.id

    f.broker.beginExecuteCall!({ callId: "exec_bg", sessionId: "ses_owner", messageId: "msg_1" })
    f.broker.beginExecuteCall!({ callId: "exec_fg", sessionId: "ses_owner", messageId: "msg_1" })
    await f.broker.beginToolActivity!({
      callId: "nested_bg",
      sessionId: "ses_owner",
      messageId: "msg_1",
      boxKeys: ["worker-1"],
      nested: true,
    })
    await f.broker.beginToolActivity!({
      callId: "top_parallel",
      sessionId: "ses_owner",
      messageId: "msg_1",
      boxKeys: ["worker-2"],
      nested: false,
    })

    // exec_bg moves to background; exec_fg finishes. Neither nested_bg nor top_parallel is cleared.
    f.broker.handleToolEvent!("success", { callId: "exec_bg", jobId: "cm_1" })
    f.broker.handleToolEvent!("success", { callId: "exec_fg" })
    f.clock.advance(60_000)
    await f.broker.refresh({ repos: false })
    expect((await f.broker.reapTasks()).expired).toBe(0)

    // Foreground turn interruption clears top_parallel (not backgrounded), keeps nested_bg (cm_1).
    expect(f.broker.handleSessionEvent!("interrupted", "ses_owner")).toBe(0)
    f.clock.advance(60_000)
    await f.broker.refresh({ repos: false })
    expect((await f.broker.reapTasks()).expired).toBe(1)
    expect(f.db.getTask(a)?.status).toBe("claimed")
    expect(f.db.getTask(b)?.status).toBe("expired")

    // Cancelling cm_1 clears nested_bg without execute.after and refreshes grace.
    f.broker.handleJobEvent!({ jobId: "cm_1", status: "cancelled" })
    const cancelledAt = f.clock.now()
    expect(f.db.getTask(a)?.heartbeat_at_ms).toBe(cancelledAt)
    f.clock.advance(31_000)
    await f.broker.refresh({ repos: false })
    expect((await f.broker.reapTasks()).expired).toBe(1)
    expect(f.db.getTask(a)?.status).toBe("expired")

    // Top-level backgrounded call: out-of-order job cancel before tool.success settles immediately,
    // and session.deleted clears an active backgrounded call.
    const c = f.broker.pick({ title: "c", box: "worker-1", caller_session: "ses_owner", grace_sec: 30 }).task!.id
    const d = f.broker.pick({ title: "d", box: "worker-2", caller_session: "ses_owner", grace_sec: 30 }).task!.id
    await f.broker.beginToolActivity!({ callId: "top_ooo", sessionId: "ses_owner", boxKeys: ["worker-1"] })
    f.broker.handleJobEvent!({ jobId: "cm_ooo", status: "cancelled" })
    f.broker.handleToolEvent!("success", { callId: "top_ooo", jobId: "cm_ooo" })

    await f.broker.beginToolActivity!({ callId: "top_bg", sessionId: "ses_owner", boxKeys: ["worker-2"] })
    f.broker.handleToolEvent!("success", { callId: "top_bg", jobId: "cm_live" })
    f.broker.handleSessionEvent!("failed", "ses_owner")
    f.clock.advance(60_000)
    await f.broker.refresh({ repos: false })
    expect((await f.broker.reapTasks()).expired).toBe(1)
    expect(f.db.getTask(c)?.status).toBe("expired")
    expect(f.db.getTask(d)?.status).toBe("claimed")

    f.broker.handleSessionEvent!("deleted", "ses_owner")
    f.clock.advance(31_000)
    await f.broker.refresh({ repos: false })
    expect((await f.broker.reapTasks()).expired).toBe(1)
    expect(f.db.getTask(d)?.status).toBe("expired")

    // Ending the sole execute on a message clears an unawaited nested call,
    // without clearing a parallel top-level call (nested: false) on the same message.
    const e = f.broker.pick({ title: "e", box: "worker-1", caller_session: "ses_owner", grace_sec: 30 }).task!.id
    const h = f.broker.pick({ title: "h", box: "worker-2", caller_session: "ses_owner", grace_sec: 30 }).task!.id
    f.broker.beginExecuteCall!({ callId: "exec_only", sessionId: "ses_owner", messageId: "msg_2" })
    await f.broker.beginToolActivity!({
      callId: "unawaited_nested",
      sessionId: "ses_owner",
      messageId: "msg_2",
      boxKeys: ["worker-1"],
      nested: true,
    })
    await f.broker.beginToolActivity!({
      callId: "top_sibling",
      sessionId: "ses_owner",
      messageId: "msg_2",
      boxKeys: ["worker-2"],
      nested: false,
    })
    f.broker.handleToolEvent!("success", { callId: "exec_only" })
    f.clock.advance(31_000)
    await f.broker.refresh({ repos: false })
    expect((await f.broker.reapTasks()).expired).toBe(1)
    expect(f.db.getTask(e)?.status).toBe("expired")
    expect(f.db.getTask(h)?.status).toBe("claimed")
  })

  test("offline box stays held during an in-flight copy and expires with needs_clean after it fails", async () => {
    const f = await activityFleet()
    const t1 = f.broker.pick({ title: "w1", box: "worker-1", caller_session: "ses_owner", grace_sec: 30 }).task!.id
    await f.broker.beginToolActivity!({ callId: "copy_off", sessionId: "ses_owner", boxKeys: ["worker-1"] })

    f.online.delete("worker-1")
    f.clock.advance(120_000)
    await f.broker.refresh({ repos: false })
    expect((await f.broker.reapTasks()).expired).toBe(0)
    expect(f.db.getTask(t1)?.status).toBe("claimed")

    await f.broker.endToolActivity!({ callId: "copy_off", sessionId: "ses_owner", boxKeys: ["worker-1"] })
    f.clock.advance(31_000)
    expect((await f.broker.reapTasks()).expired).toBe(1)
    expect(f.db.getTask(t1)?.status).toBe("expired")
    expect(f.db.getBox("worker-1")?.needs_clean).toBe(1)
  })
})

describe("durable wait queue across broker reload", () => {
  interface BoxSpec {
    cores: number
    ramGiB: number
    transport?: "ssh" | "paired"
  }

  function tierA(spec: BoxSpec, key: string): string {
    return [
      "os=Linux",
      "arch=x86_64",
      "cores=" + spec.cores,
      "load1=0.2",
      "load5=0.2",
      "load15=0.2",
      "cpu_active=100",
      "cpu_total=2000",
      "mem_total=" + Math.round(spec.ramGiB * 1024 * 1024 * 1024),
      "mem_avail=" + Math.round(spec.ramGiB * 1024 * 1024 * 1024 * 0.75),
      "mem_used=" + Math.round(spec.ramGiB * 1024 * 1024 * 1024 * 0.25),
      "psi_some=0.0",
      "psi_full=0.0",
      "boot_id=boot-" + key,
      "machine_uid=uid-" + key,
      "disk_total=400000000000",
      "disk_free=250000000000",
      "ext_claims=0",
    ].join("\n")
  }

  function createHarness(specs: Record<string, BoxSpec>, graceMs = 30_000) {
    const dir = mkdtempSync(path.join(tmpdir(), "poller-durable-q-"))
    const dbPath = path.join(dir, "fleet.db")
    let ms = 10_000_000
    const startedShells: Array<{ id: string; boxKey: string; command: string; brokerTag: string }> = []
    let shellSeq = 0
    const titles = new Map<string, string>()
    const opened: Array<ReturnType<typeof createBroker>> = []

    const makeTransportFor = (brokerTag: string): BoxTransportRunner => ({
      async getServerInfo() {
        return { hostname: "fleet-host" }
      },
      async listPairedMachines() {
        return Object.entries(specs)
          .filter(([, spec]) => spec.transport === "paired")
          .map(([key]): PairedMachineInfo => ({
            id: key,
            status: { type: "online", os: "linux", arch: "x86_64" },
          }))
      },
      async runOnBox(box, script) {
        if (script.includes("emit_repo")) return ""
        return tierA(specs[box.key] ?? { cores: 4, ramGiB: 8 }, box.key)
      },
      async startShell(boxKey, command) {
        const id = "sh_" + ++shellSeq
        startedShells.push({ id, boxKey, command, brokerTag })
        return { id, status: "running" }
      },
      async getShell(): Promise<ShellStatusInfo> {
        return { status: "running", exitCode: null }
      },
      async getSessionTitle(sessionId: string) {
        return titles.get(sessionId) ?? null
      },
    })

    const open = (tag = "b", overrides: Partial<PluginOptions> & { realClock?: boolean } = {}) => {
      const { realClock, ...rest } = overrides
      const broker = createBroker({
        dbPath,
        transport: makeTransportFor(tag),
        poll: false,
        boxesFile: path.join(dir, "missing-boxes.json"),
        queueReconnectGraceMs: graceMs,
        ...(realClock ? {} : { now: () => ms, sleep: async (d: number) => { ms += d } }),
        ...rest,
      })
      opened.push(broker)
      return broker
    }

    const seed = async (broker: ReturnType<typeof createBroker>) => {
      for (const [key, spec] of Object.entries(specs)) {
        broker.register({
          key,
          name: key,
          transport: spec.transport ?? "ssh",
          address: spec.transport === "paired" ? key : key + ".example.internal",
        })
      }
      await broker.refresh({ repos: false })
    }

    const freeTask = async (broker: ReturnType<typeof createBroker>, taskId: string) => {
      const released = broker.release(taskId, { status: "done" })
      expect(released).not.toBeNull()
      await broker.cleanupTask?.(released!.box_key, released!.id)
    }

    const dispose = () => {
      for (const broker of opened.splice(0)) {
        try { broker.stop() } catch {}
        try { broker.db.close() } catch {}
      }
      rmSync(dir, { recursive: true, force: true })
    }

    return {
      dir,
      dbPath,
      now: () => ms,
      advance: (delta: number) => { ms += delta },
      startedShells,
      titles,
      open,
      seed,
      freeTask,
      dispose,
    }
  }

  test("preserves queue position, enqueued_at_ms, and capped deadline across stop/reopen for wait_id and claim_key", async () => {
    const h = createHarness({ "worker-1": { cores: 4, ramGiB: 8 } })
    try {
      const b1 = h.open("b1")
      await h.seed(b1)
      const held = b1.pick({ title: "hold", caller_session: "ses_hold" })
      expect(held.ok).toBe(true)

      const t0 = h.now()
      const a1 = b1.pickOrWait({ title: "A", caller_session: "ses_a", queue: true, queue_wait_ms: 60_000 })
      h.advance(1_000)
      const bWait1 = b1.pickOrWait({
        title: "B",
        caller_session: "ses_b",
        claim_key: "ck-b",
        queue: true,
        queue_wait_ms: 60_000,
      })

      h.advance(4_000) // t0 + 5_000
      b1.stop()
      const [stoppedA, stoppedB] = await Promise.all([a1, bWait1])
      expect(stoppedA.ok).toBe(false)
      expect(stoppedA.reason).toBe("broker stopped")
      expect(stoppedA.retryable).toBe(true)
      expect(stoppedA.retry_until_ms).toBe(t0 + 35_000)
      expect(stoppedB.retryable).toBe(true)
      b1.db.close()

      h.advance(2_000) // t0 + 7_000
      h.titles.set("ses_a", "Session A")
      const b2 = h.open("b2")
      const snap = await b2.snapshotWithTitles()
      expect(snap.wait_queue?.map((e) => [e.title, e.state, e.reconnect_until_ms, e.session_title])).toEqual([
        ["A", "detached", t0 + 35_000, "Session A"],
        ["B", "detached", t0 + 35_000, null],
      ])

      // Newcomer C arrives first, then B retries via claim_key, then A retries via wait_id.
      const c2 = b2.pickOrWait({ title: "C", caller_session: "ses_c", queue: true, queue_wait_ms: 60_000 })
      const b2Wait = b2.pickOrWait({
        title: "B",
        caller_session: "ses_b",
        claim_key: "ck-b",
        queue: true,
        queue_wait_ms: 20_000, // shorter retry shortens deadline
      })
      const a2 = b2.pickOrWait({
        title: "A",
        caller_session: "ses_a",
        wait_id: stoppedA.wait_id,
        queue: true,
        queue_wait_ms: 300_000, // longer retry never extends past original deadline
      })

      const listed = b2.listWaitQueue()
      expect(listed.map((e) => [e.title, e.position, e.state])).toEqual([
        ["A", 1, "attached"],
        ["B", 2, "attached"],
        ["C", 3, "attached"],
      ])
      expect(listed[0].id).toBe(stoppedA.wait_id)
      expect(listed[0].deadline_ms).toBe(t0 + 60_000)
      expect(listed[1].id).toBe(stoppedB.wait_id)
      expect(listed[1].deadline_ms).toBe(t0 + 27_000)

      h.advance(3_000) // t0 + 10_000
      await h.freeTask(b2, held.task!.id)
      const gotA = await a2
      expect(gotA.ok).toBe(true)
      expect(gotA.task?.title).toBe("A")
      expect(gotA.queued_wait_ms).toBe(10_000)

      await h.freeTask(b2, gotA.task!.id)
      const gotB = await b2Wait
      expect(gotB.ok).toBe(true)
      expect(gotB.task?.title).toBe("B")

      await h.freeTask(b2, gotB.task!.id)
      const gotC = await c2
      expect(gotC.ok).toBe(true)
      expect(gotC.task?.title).toBe("C")
      expect(b2.listWaitQueue()).toHaveLength(0)
    } finally {
      h.dispose()
    }
  })

  test("persists per-size round-robin fairness across reload and simulates rotation for detached holds", async () => {
    const h = createHarness({
      s1: { cores: 4, ramGiB: 8 },
      l1: { cores: 8, ramGiB: 16 },
    })
    try {
      const b1 = h.open("b1")
      await h.seed(b1)
      const heldS = b1.pick({ title: "hold-s", box: "s1", caller_session: "ses_hold" })
      const heldL = b1.pick({ title: "hold-l", box: "l1", caller_session: "ses_hold" })

      const a1 = b1.pickOrWait({ title: "A1", caller_session: "ses_a", claim_key: "a1", queue: true, queue_wait_ms: 60_000 })
      const a2 = b1.pickOrWait({ title: "A2", caller_session: "ses_a", claim_key: "a2", queue: true, queue_wait_ms: 60_000 })
      const bWait = b1.pickOrWait({ title: "B1", caller_session: "ses_b", claim_key: "b1", queue: true, queue_wait_ms: 60_000 })

      // Grant A1 before reload; ses_a now has a small grant, not a large grant.
      await h.freeTask(b1, heldS.task!.id)
      const gotA1 = await a1
      expect(gotA1.ok).toBe(true)

      b1.stop()
      await Promise.all([a2, bWait])
      b1.db.close()

      const b2 = h.open("b2")
      const a2Retry = b2.pickOrWait({ title: "A2", caller_session: "ses_a", claim_key: "a2", queue: true, queue_wait_ms: 60_000 })
      const b1Retry = b2.pickOrWait({ title: "B1", caller_session: "ses_b", claim_key: "b1", queue: true, queue_wait_ms: 60_000 })
      const aLarge = b2.pickOrWait({ title: "AL", size: "large", caller_session: "ses_a", queue: true, queue_wait_ms: 60_000 })
      const bLarge = b2.pickOrWait({ title: "BL", size: "large", caller_session: "ses_b", queue: true, queue_wait_ms: 60_000 })

      // Small: B1 goes before A2 because ses_a's pre-reload small grant persisted.
      await h.freeTask(b2, gotA1.task!.id)
      const gotB1 = await b1Retry
      expect(gotB1.task?.title).toBe("B1")

      // Large: ses_a's small grant must not penalize AL ahead of BL.
      await h.freeTask(b2, heldL.task!.id)
      const gotAL = await aLarge
      expect(gotAL.task?.title).toBe("AL")

      b2.stop()
      await Promise.all([a2Retry, bLarge])
    } finally {
      h.dispose()
    }

    // Two detached waits from ses_a (A1, A2) must only hold one of two free boxes ahead of B1.
    const h2 = createHarness({
      "worker-1": { cores: 4, ramGiB: 8 },
      "worker-2": { cores: 4, ramGiB: 8 },
    })
    try {
      const b1 = h2.open("b1")
      await h2.seed(b1)
      const hold1 = b1.pick({ title: "h1", box: "worker-1", caller_session: "ses_hold" })
      const hold2 = b1.pick({ title: "h2", box: "worker-2", caller_session: "ses_hold" })
      const a1 = b1.pickOrWait({ title: "A1", caller_session: "ses_a", claim_key: "a1", queue: true, queue_wait_ms: 60_000 })
      const a2 = b1.pickOrWait({ title: "A2", caller_session: "ses_a", claim_key: "a2", queue: true, queue_wait_ms: 60_000 })
      const bWait = b1.pickOrWait({ title: "B1", caller_session: "ses_b", claim_key: "b1", queue: true, queue_wait_ms: 60_000 })
      b1.stop()
      await Promise.all([a1, a2, bWait])
      b1.db.close()

      const b2 = h2.open("b2")
      await h2.freeTask(b2, hold1.task!.id)
      await h2.freeTask(b2, hold2.task!.id)
      // Neither detached A1 nor A2 was ghost-granted.
      expect(b2.db.listTasks({ activeOnly: true })).toHaveLength(0)

      // A2 retrying first must wait behind both detached A1 and detached B1.
      const a2Retry = b2.pickOrWait({ title: "A2", caller_session: "ses_a", claim_key: "a2", queue: true, queue_wait_ms: 60_000 })
      expect(b2.db.listTasks({ activeOnly: true })).toHaveLength(0)

      // B1 retrying gets the second free box immediately; A1 still holds the first.
      const b1Got = await b2.pickOrWait({ title: "B1", caller_session: "ses_b", claim_key: "b1", queue: true, queue_wait_ms: 60_000 })
      expect(b1Got.ok).toBe(true)
      expect(b1Got.box).toBe("worker-2")

      // A1 retrying gets the first box; A2 stays queued.
      const a1Got = await b2.pickOrWait({ title: "A1", caller_session: "ses_a", claim_key: "a1", queue: true, queue_wait_ms: 60_000 })
      expect(a1Got.ok).toBe(true)
      expect(a1Got.box).toBe("worker-1")
      expect(b2.listWaitQueue().map((e) => e.title)).toEqual(["A2"])

      b2.stop()
      await a2Retry
    } finally {
      h2.dispose()
    }
  })

  test("never ghost-grants detached tickets, holds briefly against jumpers, and unblocks on expiry without sniping", async () => {
    const h = createHarness({ "worker-1": { cores: 4, ramGiB: 8 } }, 10_000)
    try {
      const b1 = h.open("b1")
      await h.seed(b1)
      const held = b1.pick({ title: "hold", caller_session: "ses_hold" })
      const a1 = b1.pickOrWait({ title: "A", caller_session: "ses_a", claim_key: "ck-a", queue: true, queue_wait_ms: 60_000 })
      const bWait = b1.pickOrWait({ title: "B", caller_session: "ses_b", claim_key: "ck-b", queue: true, queue_wait_ms: 60_000 })
      b1.stop()
      const [stoppedA] = await Promise.all([a1, bWait])
      b1.db.close()

      const b2 = h.open("b2")
      await h.freeTask(b2, held.task!.id)
      b2.drainWaitQueue()
      expect(b2.db.listTasks({ activeOnly: true })).toHaveLength(0)

      // B retries while A is still detached: held back, not granted.
      const bRetry = b2.pickOrWait({ title: "B", caller_session: "ses_b", claim_key: "ck-b", queue: true, queue_wait_ms: 60_000 })
      expect(b2.db.listTasks({ activeOnly: true })).toHaveLength(0)

      // Non-queued newcomer C cannot jump ahead of detached A, and pinned C is not unsatisfiable.
      const cPick = b2.pick({ title: "C", caller_session: "ses_c", box: "worker-1" })
      expect(cPick.ok).toBe(false)
      expect(cPick.unsatisfiable).not.toBe(true)
      expect(cPick.reason).toContain("held for reconnecting queued waiter " + stoppedA.wait_id)

      // Pinned hardware mismatch on a held box still fails fast as unsatisfiable.
      const badPin = b2.pick({ title: "too big", caller_session: "ses_c", box: "worker-1", size: "large" })
      expect(badPin.ok).toBe(false)
      expect(badPin.unsatisfiable).toBe(true)

      // dry_run by A sees the box as available without consuming A's ticket.
      const dry = b2.pick({ title: "A", caller_session: "ses_a", claim_key: "ck-a", dry_run: true })
      expect(dry.ok).toBe(true)
      expect(b2.db.getWait(stoppedA.wait_id!)?.state).toBe("detached")

      // A's reconnect window expires. A newcomer calling pick() before drain must
      // not snipe worker-1 ahead of already-attached B.
      h.advance(10_000)
      const snipe = b2.pick({ title: "sniper", caller_session: "ses_c" })
      expect(snipe.ok).toBe(false)
      const gotB = await bRetry
      expect(gotB.ok).toBe(true)
      expect(gotB.task?.title).toBe("B")
      expect(b2.db.getWait(stoppedA.wait_id!)).toBeNull()
      // Only hold and B ever existed; A was never ghost-granted.
      expect(b2.db.listTasks().map((t) => t.title).sort()).toEqual(["B", "hold"])
    } finally {
      h.dispose()
    }
  })

  test("detached expiry timer wakes a waiting caller without a manual drain", async () => {
    const h = createHarness({ "worker-1": { cores: 4, ramGiB: 8 } }, 40)
    try {
      const b1 = h.open("b1", { realClock: true })
      await h.seed(b1)
      const held = b1.pick({ title: "hold", caller_session: "ses_hold" })
      const a = b1.pickOrWait({ title: "A", caller_session: "ses_a", queue: true, queue_wait_ms: 10_000 })
      b1.stop()
      await a
      b1.db.close()

      const b2 = h.open("b2", { realClock: true })
      await h.freeTask(b2, held.task!.id)
      const b = b2.pickOrWait({ title: "B", caller_session: "ses_b", queue: true, queue_wait_ms: 10_000 })
      const gotB = await b
      expect(gotB.ok).toBe(true)
      expect(gotB.task?.title).toBe("B")
      expect(b2.listWaitQueue()).toHaveLength(0)
    } finally {
      h.dispose()
    }
  })

  test("detached waiters do not cause head-of-line blocking and resuming a detached large waiter drains small fallback", async () => {
    const h = createHarness({
      s1: { cores: 4, ramGiB: 8 },
      l1: { cores: 8, ramGiB: 16 },
      l2: { cores: 8, ramGiB: 16 },
    })
    try {
      const b1 = h.open("b1")
      await h.seed(b1)
      const holdS1 = b1.pick({ title: "hs1", box: "s1", caller_session: "ses_hold" })
      const holdL1 = b1.pick({ title: "hl1", box: "l1", caller_session: "ses_hold" })
      const holdL2 = b1.pick({ title: "hl2", box: "l2", caller_session: "ses_hold" })

      const longSmall = b1.pickOrWait({ title: "long-s", kind: "hunt", caller_session: "ses_long", queue: true, queue_wait_ms: 60_000 })
      const largeWait = b1.pickOrWait({ title: "large", size: "large", caller_session: "ses_large", claim_key: "ck-l", queue: true, queue_wait_ms: 60_000 })
      b1.stop()
      await Promise.all([longSmall, largeWait])
      b1.db.close()

      const b2 = h.open("b2")
      // Free s1 (the sole small box, reserved for short work): detached long-s and
      // detached large must not block a short small pick.
      await h.freeTask(b2, holdS1.task!.id)
      const shortSmall = b2.pick({ title: "short-s", kind: "test", caller_session: "ses_short" })
      expect(shortSmall.ok).toBe(true)
      expect(shortSmall.box).toBe("s1")

      // Free both large boxes while s1 is busy: detached large holds large boxes
      // back from a small exclusive fallback, while readonly is never blocked.
      await h.freeTask(b2, holdL1.task!.id)
      await h.freeTask(b2, holdL2.task!.id)
      const ro = b2.pick({ title: "ro", mode: "readonly", caller_session: "ses_ro" })
      expect(ro.ok).toBe(true)

      const smallFallback = b2.pickOrWait({ title: "small-fb", caller_session: "ses_fb", queue: true, queue_wait_ms: 60_000 })
      expect(b2.listWaitQueue().some((e) => e.title === "small-fb" && e.state === "attached")).toBe(true)

      // Resuming the detached large waiter takes l1 and immediately drains small-fb onto l2.
      const gotLarge = await b2.pickOrWait({ title: "large", size: "large", caller_session: "ses_large", claim_key: "ck-l", queue: true, queue_wait_ms: 60_000 })
      expect(gotLarge.ok).toBe(true)
      expect(gotLarge.box).toBe("l1")
      const gotFb = await smallFallback
      expect(gotFb.ok).toBe(true)
      expect(gotFb.box).toBe("l2")
    } finally {
      h.dispose()
    }
  })

  test("hard crash recovery detaches orphaned tickets and fences out a superseded broker", async () => {
    const h = createHarness({ "worker-1": { cores: 4, ramGiB: 8 } })
    try {
      const b1 = h.open("b1")
      await h.seed(b1)
      const held = b1.pick({ title: "hold", caller_session: "ses_hold" })
      const controller = new AbortController()
      const a1 = b1.pickOrWait(
        { title: "A", caller_session: "ses_a", claim_key: "ck-a", queue: true, queue_wait_ms: 60_000 },
        { signal: controller.signal },
      )
      const bWait1 = b1.pickOrWait({ title: "B", caller_session: "ses_b", claim_key: "ck-b", queue: true, queue_wait_ms: 60_000 })

      // Simulate crash/takeover: b2 opens the same DB without b1.stop().
      const b2 = h.open("b2")
      expect(b2.listWaitQueue().map((e) => [e.title, e.state])).toEqual([
        ["A", "detached"],
        ["B", "detached"],
      ])

      // A re-attaches on b2.
      const a2 = b2.pickOrWait({ title: "A", caller_session: "ses_a", claim_key: "ck-a", queue: true, queue_wait_ms: 60_000 })

      // Stale b1 aborting A must NOT delete b2's re-attached ticket.
      controller.abort()
      expect((await a1).reason).toBe("queue wait aborted")
      expect(b2.listWaitQueue().find((e) => e.title === "A")?.state).toBe("attached")

      // Free the box: even if stale b1 drains first, it is fenced out and cannot grant B.
      b2.db.releaseTask(held.task!.id, { status: "done", nowMs: h.now() })
      b1.drainWaitQueue()
      const staleB = await bWait1
      expect(staleB.ok).toBe(false)
      expect(staleB.reason).toBe("broker stopped")
      expect(staleB.retryable).toBe(true)
      expect(b2.db.listTasks({ activeOnly: true })).toHaveLength(0)

      // Late b1.stop() must not detach b2's attached A.
      b1.stop()
      expect(b2.listWaitQueue().find((e) => e.title === "A")?.state).toBe("attached")

      // b2 drains and grants A cleanly.
      b2.drainWaitQueue()
      const gotA = await a2
      expect(gotA.ok).toBe(true)
      expect(gotA.task?.title).toBe("A")
    } finally {
      h.dispose()
    }
  })

  test("enforces safe retry rules: strict wait_id, claim_key idempotency, ownership, compatibility, and superseding", async () => {
    const h = createHarness({
      s1: { cores: 4, ramGiB: 8 },
      l1: { cores: 8, ramGiB: 16 },
    }, 10_000)
    try {
      const b1 = h.open("b1")
      await h.seed(b1)
      const holdS = b1.pick({ title: "hs", box: "s1", caller_session: "ses_hold" })
      const holdL = b1.pick({ title: "hl", box: "l1", caller_session: "ses_hold" })

      const a = b1.pickOrWait({ title: "A", caller_session: "ses_a", claim_key: "ck-a", queue: true, queue_wait_ms: 60_000 })
      const lOther = b1.pickOrWait({ title: "L-other", size: "large", caller_session: "ses_other", queue: true, queue_wait_ms: 60_000 })
      const aId = b1.listWaitQueue().find((e) => e.title === "A")!.id

      // Cross-session reuse is rejected for both wait_id and claim_key.
      const hijackId = await b1.pickOrWait({ title: "A", caller_session: "ses_evil", wait_id: aId, queue: true })
      expect(hijackId.ok).toBe(false)
      expect(hijackId.reason).toContain("another session")
      const hijackKey = await b1.pickOrWait({ title: "A", caller_session: "ses_evil", claim_key: "ck-a", queue: true })
      expect(hijackKey.ok).toBe(false)
      expect(hijackKey.reason).toContain("another session")

      // Incompatible wait_id and mismatched claim_key are rejected without touching A.
      const jump = await b1.pickOrWait({ title: "A", size: "large", caller_session: "ses_a", wait_id: aId, queue: true })
      expect(jump.ok).toBe(false)
      expect(jump.reason).toContain("placement constraints")
      const wrongKey = await b1.pickOrWait({ title: "A", caller_session: "ses_a", wait_id: aId, claim_key: "ck-wrong", queue: true })
      expect(wrongKey.ok).toBe(false)
      expect(wrongKey.reason).toContain("claim_key")

      // Duplicate retry on the same broker supersedes the earlier caller cleanly (not retryable).
      const ctrl1 = new AbortController()
      const dup1 = b1.pickOrWait({ title: "A", caller_session: "ses_a", claim_key: "ck-a", queue: true, queue_wait_ms: 60_000 }, { signal: ctrl1.signal })
      const firstSettled = await a
      expect(firstSettled.ok).toBe(false)
      expect(firstSettled.retryable).not.toBe(true)
      expect(firstSettled.reason).toBe("queue wait superseded by retry")

      const dup2 = b1.pickOrWait({ title: "A", caller_session: "ses_a", wait_id: aId, queue: true, queue_wait_ms: 60_000 })
      expect((await dup1).reason).toBe("queue wait superseded by retry")
      // Aborting the superseded caller does not withdraw dup2.
      ctrl1.abort()
      expect(b1.listWaitQueue().filter((e) => e.id === aId)).toHaveLength(1)

      // Grant A (preserving original claim_key even though dup2 omitted it).
      await h.freeTask(b1, holdS.task!.id)
      const gotA = await dup2
      expect(gotA.ok).toBe(true)
      expect(gotA.task?.claim_key).toBe("ck-a")

      // Retrying the already-granted wait_id with claim_key returns the existing live claim.
      const replayWithKey = await b1.pickOrWait({ title: "A", caller_session: "ses_a", wait_id: aId, claim_key: "ck-a", queue: true })
      expect(replayWithKey.ok).toBe(true)
      expect(replayWithKey.existing_claim).toBe(true)
      expect(replayWithKey.task?.id).toBe(gotA.task!.id)

      // Retrying an already-granted wait_id WITHOUT claim_key fails (no duplicate grant).
      await h.freeTask(b1, gotA.task!.id)
      const replayIdOnly = await b1.pickOrWait({ title: "A", caller_session: "ses_a", wait_id: aId, queue: true })
      expect(replayIdOnly.ok).toBe(false)
      expect(replayIdOnly.reason).toContain("no longer active")
      expect(b1.db.listTasks({ activeOnly: true }).map((t) => t.id)).toEqual([holdL.task!.id])

      // Same-session incompatible claim_key reuse cannot jump the large queue; it moves to the tail.
      const holdS2 = b1.pick({ title: "hs2", box: "s1", caller_session: "ses_hold" })
      expect(holdS2.ok).toBe(true)
      const smallC = b1.pickOrWait({ title: "C-small", caller_session: "ses_c", claim_key: "ck-c", queue: true, queue_wait_ms: 60_000 })
      const smallCId = b1.listWaitQueue().find((e) => e.title === "C-small")!.id
      const largeC = b1.pickOrWait({ title: "C-large", size: "large", caller_session: "ses_c", claim_key: "ck-c", queue: true, queue_wait_ms: 60_000 })
      expect(b1.db.getWait(smallCId)?.claim_key).toBeNull()
      expect(b1.listWaitQueue().filter((e) => e.size === "large").map((e) => e.title)).toEqual(["L-other", "C-large"])

      // After reload, cancelWait and session end withdraw detached tickets immediately.
      b1.stop()
      const [stoppedLOther, stoppedSmallC, stoppedLargeC] = await Promise.all([lOther, smallC, largeC])
      expect(stoppedLOther.retryable).toBe(true)
      expect(stoppedSmallC.retryable).toBe(true)
      expect(stoppedLargeC.retryable).toBe(true)
      b1.db.close()

      const b2 = h.open("b2")
      expect(b2.cancelWait({ claim_key: "ck-c" }).map((e) => e.title)).toEqual(["C-large"])
      expect(b2.handleSessionEvent?.("interrupted", "ses_other")).toBe(1)
      expect(b2.cancelWait({ id: smallCId }).map((e) => e.title)).toEqual(["C-small"])
      expect(b2.listWaitQueue()).toHaveLength(0)

      // Expired/withdrawn claim_key alone enqueues fresh at the tail.
      const freshC = b2.pickOrWait({ title: "C-fresh", caller_session: "ses_c", claim_key: "ck-c", queue: true, queue_wait_ms: 60_000 })
      expect(b2.listWaitQueue()[0].id).not.toBe(stoppedLargeC.wait_id)
      b2.stop()
      await freshC
    } finally {
      h.dispose()
    }
  })

  test("repeated reloads do not extend reconnect_until_ms, grace 0 disables retention, and stop after db.close stays clean", async () => {
    const h = createHarness({ "worker-1": { cores: 4, ramGiB: 8 } }, 10_000)
    try {
      const b1 = h.open("b1")
      await h.seed(b1)
      b1.pick({ title: "hold", caller_session: "ses_hold" })
      const t0 = h.now()
      const a = b1.pickOrWait({ title: "A", caller_session: "ses_a", queue: true, queue_wait_ms: 60_000 })
      b1.stop()
      const stoppedA = await a
      expect(stoppedA.retry_until_ms).toBe(t0 + 10_000)
      b1.db.close()

      h.advance(6_000)
      const b2 = h.open("b2")
      b2.stop()
      b2.db.close()

      const b3 = h.open("b3")
      expect(b3.db.getWait(stoppedA.wait_id!)?.reconnect_until_ms).toBe(t0 + 10_000)
      b3.stop()
      b3.db.close()

      // Grace 0 drops tickets on stop and does not mark them retryable.
      const b4 = h.open("b4", { queueReconnectGraceMs: 0 })
      const noKeep = b4.pickOrWait({ title: "no-keep", caller_session: "ses_x", queue: true, queue_wait_ms: 60_000 })
      b4.stop()
      const noKeepRes = await noKeep
      expect(noKeepRes.retryable).not.toBe(true)
      expect(b4.db.getWait(noKeepRes.wait_id!)).toBeNull()
      b4.db.close()

      // Closing DB before stop still settles the caller cleanly without retryable.
      const b5 = h.open("b5")
      const closedWait = b5.pickOrWait({ title: "closed", caller_session: "ses_y", queue: true, queue_wait_ms: 60_000 })
      b5.db.close()
      b5.stop()
      const closedRes = await closedWait
      expect(closedRes.ok).toBe(false)
      expect(closedRes.reason).toBe("broker stopped")
      expect(closedRes.retryable).not.toBe(true)
    } finally {
      h.dispose()
    }
  })

  test("boxes.run does not persist command in _fleet_wait and returns retryable metadata before starting a shell", async () => {
    const h = createHarness({ "worker-1": { cores: 4, ramGiB: 8, transport: "paired" } })
    try {
      const b1 = h.open("b1")
      await h.seed(b1)
      const held = b1.pick({ title: "hold", caller_session: "ses_hold" })
      const secretCmd = "echo " + "TOP_SECRET_TOKEN_VALUE"
      const run1 = b1.run({
        title: "build job",
        command: secretCmd,
        caller_session: "ses_a",
        queue: true,
        queue_wait_ms: 60_000,
        wait_ms: 0,
      })
      const [row] = b1.db.listWaits()
      expect(row.request_json).not.toContain("TOP_SECRET_TOKEN_VALUE")
      expect(row.request_json).not.toContain("command")

      b1.stop()
      const stopped = await run1
      expect(stopped.ok).toBe(false)
      expect(stopped.reason).toBe("broker stopped")
      expect(stopped.retryable).toBe(true)
      expect(stopped.wait_id).toBe(row.id)
      expect(stopped.task_id).toBeNull()
      expect(stopped.shell_id).toBeNull()
      expect(h.startedShells).toHaveLength(0)
      b1.db.close()

      const b2 = h.open("b2")
      const run2 = b2.run({
        title: "build job",
        command: secretCmd,
        caller_session: "ses_a",
        wait_id: stopped.wait_id,
        queue: true,
        queue_wait_ms: 60_000,
        wait_ms: 0,
      })
      await h.freeTask(b2, held.task!.id)
      const started = await run2
      expect(started.ok).toBe(true)
      expect(started.shell_id).toBe("sh_1")
      expect(h.startedShells).toHaveLength(1)
      expect(h.startedShells[0].brokerTag).toBe("b2")
    } finally {
      h.dispose()
    }
  })

  test("shared broker proxy re-attaches in-flight pickOrWait and run across generation swap without resurrecting cancelled or aborted waits", async () => {
    const h = createHarness({ "worker-1": { cores: 4, ramGiB: 8, transport: "paired" } })
    const registry = __sharedBrokerRegistryForTests()
    const key = path.resolve(h.dbPath)
    const opts: PluginOptions = {
      dbPath: h.dbPath,
      poll: false,
      boxesFile: path.join(h.dir, "missing-boxes.json"),
      serverUrl: "http://127.0.0.1:9",
      queueReconnectGraceMs: 30_000,
    }
    const flush = async () => {
      for (let i = 0; i < 6; i++) await Promise.resolve()
    }
    let loc1: ReturnType<typeof getSharedBroker> | null = null
    let loc2: ReturnType<typeof getSharedBroker> | null = null
    const extraBrokers: Array<ReturnType<typeof createBroker>> = []
    try {
      loc1 = getSharedBroker(opts)
      const initial = registry.get(key)!
      extraBrokers.push(initial.broker)

      // Install a fake-transport broker as generation 1 so refresh/run/cleanup never hit the network.
      const gen1 = h.open("gen1", { realClock: true })
      await h.seed(gen1)
      initial.broker.stop()
      initial.broker.db.close()
      registry.set(key, { broker: gen1, refs: initial.refs, gen: Symbol("gen-1"), proxy: initial.proxy })

      const held = loc1.broker.pick({ title: "hold", caller_session: "ses_hold" })
      expect(held.ok).toBe(true)

      const enqueuedIds: string[] = []
      const waitA = loc1.broker.pickOrWait(
        { title: "A", caller_session: "ses_a", queue: true, queue_wait_ms: 60_000 },
        { onEnqueue: (id) => enqueuedIds.push(id) },
      )
      const abortCtrl = new AbortController()
      const waitAbort = loc1.broker.pickOrWait(
        { title: "AbortMe", caller_session: "ses_abort", queue: true, queue_wait_ms: 60_000 },
        { signal: abortCtrl.signal },
      )
      const waitCancel = loc1.broker.pickOrWait({
        title: "CancelMe",
        caller_session: "ses_cancel",
        queue: true,
        queue_wait_ms: 60_000,
      })
      const runB = loc1.broker.run({
        title: "RunB",
        command: "echo ok",
        caller_session: "ses_b",
        queue: true,
        queue_wait_ms: 60_000,
        wait_ms: 0,
      })
      const cancelId = loc1.broker.listWaitQueue().find((e) => e.title === "CancelMe")!.id
      const origDeadlineA = loc1.broker.listWaitQueue().find((e) => e.title === "A")!.deadline_ms

      // Multi-Location generation swap via getSharedBroker (stops gen1, installs gen2).
      loc2 = getSharedBroker(opts)
      const gen2Default = registry.get(key)!.broker
      extraBrokers.push(gen2Default)
      // Synchronously in the swap gap: enqueue C, cancel CancelMe, and abort AbortMe.
      const waitC = loc2.broker.pickOrWait({ title: "C", caller_session: "ses_c", queue: true, queue_wait_ms: 60_000 })
      expect(loc2.broker.cancelWait({ id: cancelId })).toHaveLength(1)
      abortCtrl.abort()

      await flush()
      const [abortedRes, cancelledRes] = await Promise.all([waitAbort, waitCancel])
      expect(abortedRes.ok).toBe(false)
      expect(abortedRes.reason).toBe("queue wait aborted")
      expect(cancelledRes.ok).toBe(false)
      expect(cancelledRes.reason).toContain("no longer active")
      // onEnqueue fired only once for A, and A kept its original deadline and position ahead of RunB and C.
      expect(enqueuedIds).toHaveLength(1)
      expect(loc2.broker.listWaitQueue().map((e) => [e.title, e.state])).toEqual([
        ["A", "attached"],
        ["RunB", "attached"],
        ["C", "attached"],
      ])
      expect(loc2.broker.listWaitQueue()[0].deadline_ms).toBe(origDeadlineA)

      // Create-before-stop swap onto a fake-transport gen3 to verify run() executes on gen3 only.
      const gen3 = h.open("gen3", { realClock: true })
      const prev = registry.get(key)!
      registry.set(key, { broker: gen3, refs: prev.refs, gen: prev.gen })
      prev.broker.stop()
      await flush()

      expect(loc1.broker.listWaitQueue().map((e) => [e.title, e.state])).toEqual([
        ["A", "attached"],
        ["RunB", "attached"],
        ["C", "attached"],
      ])

      await h.freeTask(gen3, held.task!.id)
      const gotA = await waitA
      expect(gotA.ok).toBe(true)
      expect(gotA.task?.title).toBe("A")

      await h.freeTask(gen3, gotA.task!.id)
      const gotRunB = await runB
      expect(gotRunB.ok).toBe(true)
      expect(h.startedShells).toHaveLength(1)
      expect(h.startedShells[0].brokerTag).toBe("gen3")

      // Releasing the last holder closes cleanly and returns retryable without hanging.
      loc1.releaseRef()
      loc1 = null
      loc2.releaseRef()
      loc2 = null
      const stoppedC = await waitC
      expect(stoppedC.ok).toBe(false)
      expect(stoppedC.reason).toBe("broker stopped")
      expect(stoppedC.retryable).toBe(true)
      expect(stoppedC.wait_id).toBeDefined()
    } finally {
      try { loc1?.releaseRef() } catch {}
      try { loc2?.releaseRef() } catch {}
      for (const b of extraBrokers) {
        try { b.stop() } catch {}
        try { b.db.close() } catch {}
      }
      h.dispose()
    }
  })
})
