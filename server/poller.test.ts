import { afterEach, describe, expect, test } from "bun:test"
import { mkdtempSync, rmSync, writeFileSync } from "node:fs"
import { tmpdir } from "node:os"
import path from "node:path"

import { FleetDb } from "./db.ts"
import { __sharedBrokerRegistryForTests, createBroker, getSharedBroker } from "./poller.ts"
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
          current_count: 0,
          current_max_ms: null,
        })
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
