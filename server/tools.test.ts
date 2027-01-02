/**
 * Contract tests for the OpenCode plugin surface: the plain `boxes` RPC definition, its handlers, and the
 * ten `boxes.*` Code Mode tools. A fake `FleetBroker` keeps these fast and independent of SQLite.
 */
import { describe, expect, test } from "bun:test"
import { mkdtempSync, rmSync } from "node:fs"
import { tmpdir } from "node:os"
import path from "node:path"
import plugin, {
  createRpcHandlers,
  createToolDefinitions,
  extractRemoteToolBoxKeys,
  isRemoteActivityTool,
  parseJobEvent,
  parseMachinePathBoxKey,
  parseSessionEndEvent,
  parseShellEvent,
  parseToolEvent,
  parseWorkdirBoxKey,
  registerBoxesTools,
  registerShellCommandHook,
  registerToolHooks,
} from "../server.ts"
import { BoxesRpc } from "./rpc.ts"
import { TASK_RETENTION_MS } from "./types.ts"

const GIB = 1024 * 1024 * 1024

const WORKER_BOX = {
  id: 2,
  key: "mac",
  name: "mac",
  is_master: 0,
  machine_uid: "uid-mac",
  transport: "paired",
  address: "machine-mac",
  role: "worker",
  state: "active",
  os: "darwin",
  arch: "arm64",
  cores: 12,
  ram_bytes: 32 * GIB,
  disk_bytes: 512 * GIB,
  max_slots: 2,
  load_ceiling: 12,
  tags: ["darwin", "fast"],
  scan_roots: ["~/projects"],
  boot_id: "boot-1",
  worker_version: "0.2.0",
  connection_type: "paired",
  connection_path: null,
  connection_rtt_ms: 12,
  last_seen_ms: 1_000,
  last_repo_scan_ms: 900,
  last_error: null,
  notes: null,
  needs_clean: 0,
  dirty_reason: null,
  created_at_ms: 1,
  updated_at_ms: 1_000,
}

const TASK = {
  id: "task-1",
  claim_key: "claim-1",
  box_id: 2,
  box_key: "mac",
  title: "refactor",
  kind: "agent",
  owner_session: "ses_owner",
  owner_agent: "build",
  shell_id: "shell-1",
  mode: "exclusive",
  est_ram_bytes: 2 * GIB,
  est_cores: 2,
  status: "running",
  fence: 1,
  created_at_ms: 1_000,
  heartbeat_at_ms: 2_000,
  lease_expires_at_ms: 602_000,
  ended_at_ms: null,
  error: null,
  last_output_size: 0,
  last_progress_at_ms: 2_000,
  hung_since_ms: null,
  hung_reason: null,
  repos: [
    {
      task_id: "task-1",
      repo_slug: "anomalyco/opencode",
      checkout_path: "/work/opencode",
      target_commit: "abcdef123",
      target_branch: "dev",
      mode: "exclusive",
      active_lock: 1,
    },
  ],
}

const SNAPSHOT = {
  generated_at_ms: 3_000,
  server_hostname: "master",
  db_path: "/tmp/fake.db",
  polling: false,
  last_poll_at_ms: 2_900,
  interval_ms: 15_000,
  free_workers_by_size: { small: 0, large: 1 },
  boxes: [
    {
      id: 1,
      key: "local",
      name: "master",
      is_master: true,
      transport: "local",
      role: "master",
      state: "active",
      status: "online",
      os: "linux",
      arch: "x64",
      cores: 16,
      ram_bytes: 64 * GIB,
      size: "large",
      max_slots: 4,
      tags: [],
      worker_version: null,
      connection: null,
      last_seen_ms: 3_000,
      last_repo_scan_ms: null,
      last_error: null,
      needs_clean: false,
      dirty_reason: null,
      latest: null,
      history: [],
      active_tasks: [],
      checkouts: [],
    },
    {
      id: 2,
      key: "mac",
      name: "mac",
      is_master: false,
      transport: "paired",
      role: "worker",
      state: "active",
      status: "online",
      os: "darwin",
      arch: "arm64",
      cores: 12,
      ram_bytes: 32 * GIB,
      size: "large",
      max_slots: 2,
      tags: ["darwin"],
      worker_version: "0.2.0",
      connection: { type: "paired", path: null, rtt_ms: 12 },
      last_seen_ms: 3_000,
      last_repo_scan_ms: 2_000,
      last_error: null,
      needs_clean: false,
      dirty_reason: null,
      latest: {
        box_id: 2,
        at_ms: 3_000,
        load1: 2.5,
        load5: 2,
        load15: 1.5,
        cpu_pct: 21,
        mem_used: 8 * GIB,
        mem_avail: 20 * GIB,
        mem_total: 32 * GIB,
        pressure: "normal",
        psi_some: 0,
        psi_full: 0,
        disk_free: 200 * GIB,
        disk_total: 512 * GIB,
        ext_claims: 0,
      },
      history: [],
      active_tasks: [TASK],
      checkouts: [
        {
          box_id: 2,
          path: "/work/opencode",
          common_git_dir: "/work/opencode/.git",
          repo_slug: "anomalyco/opencode",
          remote_url: "https://github.com/anomalyco/opencode",
          branch: "dev",
          head_sha: "abcdef123",
          dirty: 1,
          dirty_count: 2,
          is_worktree: 0,
          owner_session: null,
          checked_at_ms: 2_000,
        },
        {
          box_id: 2,
          path: "/work/other",
          common_git_dir: "/work/other/.git",
          repo_slug: "anomalyco/other",
          remote_url: "https://github.com/anomalyco/other",
          branch: "main",
          head_sha: "1234567",
          dirty: 0,
          dirty_count: 0,
          is_worktree: 0,
          owner_session: null,
          checked_at_ms: 2_000,
        },
      ],
    },
  ],
}

function createFakeBroker() {
  const calls = {
    start: 0,
    stop: 0,
    snapshotLimits: [] as any[],
    register: [] as any[],
    remove: [] as string[],
    pick: [] as any[],
    run: [] as any[],
    refresh: [] as any[],
    refreshRepos: [] as any[],
    clean: [] as any[],
    release: [] as any[],
    setState: [] as any[],
    shellEvents: [] as any[],
    pickOrWait: [] as any[],
    cancelWait: [] as any[],
    sessionEvents: [] as any[],
    listCheckouts: [] as any[],
    changeListeners: [] as Array<() => void>,
  }
  const checkouts = [
    { ...SNAPSHOT.boxes[1].checkouts[0], box_key: "mac", box_name: "mac" },
    { ...SNAPSHOT.boxes[1].checkouts[1], box_key: "mac", box_name: "mac" },
  ]
  const broker = {
    db: {
      listCheckouts: (filter: any = {}) => {
        calls.listCheckouts.push(filter)
        return checkouts.filter(
          (row) =>
            (filter.boxKey === undefined || row.box_key === filter.boxKey) &&
            (filter.repo === undefined || row.repo_slug === filter.repo),
        )
      },
    } as any,
    transport: {} as any,
    dbPath: "/tmp/fake.db",
    start: () => {
      calls.start += 1
    },
    stop: () => {
      calls.stop += 1
    },
    onChange: (listener: () => void) => {
      calls.changeListeners.push(listener)
      return () => {
        const index = calls.changeListeners.indexOf(listener)
        if (index >= 0) calls.changeListeners.splice(index, 1)
      }
    },
    refresh: async (opts: any) => {
      calls.refresh.push(opts)
      return { probed: 3, errors: 1 }
    },
    refreshRepos: async (boxKey: string, targetPath?: string) => {
      calls.refreshRepos.push({ boxKey, targetPath })
      return 4
    },
    clean: async (request: any) => {
      calls.clean.push(request)
      return { dry_run: request?.dry_run !== false, total_removed: 0, total_bytes_reclaimed: 0, boxes: [] }
    },
    pick: (request: any) => {
      calls.pick.push(request)
      return {
        ok: true,
        reason: "best coverage",
        selected: {
          box_id: 2,
          box_key: "mac",
          box_name: "mac",
          transport: "paired",
          size: "large",
          admissible: true,
          admission_reasons: [],
          active_excl_tasks: 1,
          active_ro_tasks: 0,
          coverage: [1, 0, 0, 0],
          repo_matches: [
            {
              repo: "anomalyco/opencode",
              score: 4,
              tier: "exact_clean",
              checkout_path: "/work/opencode",
              common_git_dir: "/work/opencode/.git",
              head_sha: "abcdef123",
              branch: "dev",
              dirty: false,
              conflicted: false,
              needs_worktree: false,
            },
          ],
          load_eff_per_core: 0.1,
          cpu_pct: 21,
          mem_avail_eff_bytes: 20 * GIB,
          disk_free_bytes: 200 * GIB,
          sort_key: [],
          summary: "mac: exact clean",
        },
        task: TASK,
        ranked: [
          {
            box_id: 2,
            box_key: "mac",
            box_name: "mac",
            transport: "paired",
            size: "large",
            admissible: true,
            admission_reasons: [],
            active_excl_tasks: 1,
            active_ro_tasks: 0,
            coverage: [1, 0, 0, 0],
            load_eff_per_core: 0.1,
            cpu_pct: 21,
            mem_avail_eff_bytes: 20 * GIB,
            disk_free_bytes: 200 * GIB,
            sort_key: [],
            summary: "mac: exact clean",
          },
        ],
        excluded: [{ box_key: "local", reason: "master" }],
      }
    },
    run: async (request: any) => {
      calls.run.push(request)
      return {
        ok: true,
        box: "mac",
        task_id: "task-1",
        shell_id: "shell-1",
        workdir: "/work/opencode",
        status: "done",
        exited: true,
        exit_code: 0,
        output_tail: "hello",
        lease_released: true,
        selected: null,
        reason: "picked mac",
      }
    },
    register: (input: any) => {
      calls.register.push(input)
      return { ...WORKER_BOX, ...input }
    },
    remove: (key: string) => {
      calls.remove.push(key)
      return true
    },
    setState: (key: string, state: string) => {
      calls.setState.push({ key, state })
      return state === "retired" ? null : { ...WORKER_BOX, state }
    },
    release: (taskId: string, opts: any) => {
      calls.release.push({ taskId, opts })
      return { ...TASK, status: opts?.status ?? "done" }
    },
    handleShellEvent: (type: string, info: any) => {
      calls.shellEvents.push({ type, info })
    },
    pickOrWait: async (request: any, opts: any) => {
      calls.pickOrWait.push({ request, opts })
      return { ok: false, reason: "queue wait aborted", selected: null, task: null, ranked: [], excluded: [], wait_id: "wait_1" }
    },
    cancelWait: (selector: any) => {
      calls.cancelWait.push(selector)
      return selector.id === "wait_missing" ? [] : [{ id: selector.id ?? "wait_1", title: "queued" }]
    },
    handleSessionEvent: (type: string, sessionId: string) => {
      calls.sessionEvents.push({ type, sessionId })
      return 1
    },
    getSnapshot: (historyLimit?: number, statsWindowMs?: number) => {
      calls.snapshotLimits.push(historyLimit)
      ;(calls as any).snapshotWindows = (calls as any).snapshotWindows ?? []
      ;(calls as any).snapshotWindows.push(statsWindowMs)
      return SNAPSHOT
    },
    importBoxesFile: () => 0,
  }
  return { broker: broker as any, calls }
}

const EXPECTED_TOOLS = [
  "list",
  "register",
  "pick",
  "run",
  "release",
  "cancel_wait",
  "repos",
  "drain",
  "refresh",
  "clean",
]
const EXPECTED_METHODS = [
  "snapshot",
  "register",
  "remove",
  "pick",
  "run",
  "release",
  "cancel_wait",
  "drain",
  "repos",
  "refresh",
  "clean",
]

describe("plugin entrypoint", () => {
  test("exports the expected id and setup", () => {
    expect(plugin.id).toBe("opencode-machines-plugin")
    expect(typeof plugin.setup).toBe("function")
  })
})

describe("BoxesRpc definition", () => {
  test("declares the boxes id, eleven methods, and the changed event", () => {
    expect(BoxesRpc.id).toBe("boxes")
    expect(Object.keys(BoxesRpc.methods).sort()).toEqual([...EXPECTED_METHODS].sort())
    expect(Object.keys(BoxesRpc.methods)).toHaveLength(11)
    expect("heartbeat" in BoxesRpc.methods).toBe(false)
    for (const name of EXPECTED_METHODS) {
      const method = (BoxesRpc.methods as any)[name]
      expect(method.input.type).toBe("object")
      expect(method.output).toEqual({ type: "object" })
    }
    const schema = BoxesRpc.events.changed.schema
    expect(schema.required).toEqual(["at_ms", "boxes", "active_tasks"])
    expect(schema.additionalProperties).toBe(false)
  })

  test("rejects unknown input keys and carries the expected enums", () => {
    const registerInput = BoxesRpc.methods.register.input
    expect(registerInput.required).toEqual(["key", "transport"])
    expect(registerInput.properties.transport.enum).toEqual(["paired", "ssh", "local"])
    expect(registerInput.additionalProperties).toBe(false)

    const drainInput = BoxesRpc.methods.drain.input
    expect(drainInput.properties.state.enum).toEqual(["active", "draining", "disabled", "retired"])

    const releaseInput = BoxesRpc.methods.release.input
    expect(releaseInput.properties.status.enum).toEqual(["done", "failed", "cancelled"])

    const pickInput = BoxesRpc.methods.pick.input
    expect(pickInput.properties.repos.items.required).toEqual(["repo"])
    expect(pickInput.properties.size.type).toBe("string")
    expect(pickInput.properties.size.enum).toEqual(["small", "large"])

    const runInput = BoxesRpc.methods.run.input
    expect(runInput.required).toEqual(["command"])
    expect(runInput.properties.command.type).toBe("string")
    expect(runInput.properties.size.type).toBe("string")
    expect(runInput.properties.size.enum).toEqual(["small", "large"])
    expect(runInput.additionalProperties).toBe(false)
  })
})

describe("parseShellEvent", () => {
  test("reads the shell's file and metadata.sessionID for created and deleted events", () => {
    const created = parseShellEvent({
      type: "shell.created",
      properties: {
        info: {
          id: "sh_1",
          cwd: "worker-5:~/projects",
          file: "worker-5:/home/exedev/.cache/opencode/shell/sh_1.out",
          metadata: { sessionID: "ses_child" },
        },
      },
    })
    expect(created).toEqual({
      type: "created",
      info: {
        id: "sh_1",
        cwd: "worker-5:~/projects",
        file: "worker-5:/home/exedev/.cache/opencode/shell/sh_1.out",
        sessionID: "ses_child",
      },
    })

    // snake_case metadata and detail fallbacks are accepted too.
    const fallback = parseShellEvent({
      type: "shell.created",
      properties: {
        info: {
          shell_id: "sh_2",
          file: "worker-6:/home/exedev/.cache/opencode/shell/sh_2.out",
          metadata: { session_id: "ses_grand" },
        },
      },
    })
    expect(fallback?.info.id).toBe("sh_2")
    expect(fallback?.info.sessionID).toBe("ses_grand")
    expect(fallback?.info.file).toBe("worker-6:/home/exedev/.cache/opencode/shell/sh_2.out")
  })

  test("maps shell.exited exit codes and shell.deleted with status", () => {
    const exited = parseShellEvent({
      type: "shell.exited",
      properties: { info: { id: "sh_1", exit: 3, status: "exited" } },
    })
    expect(exited).toEqual({ type: "exited", info: { id: "sh_1", exitCode: 3, status: "exited" } })

    const deleted = parseShellEvent({
      type: "shell.deleted",
      properties: { info: { id: "sh_1", status: "killed" } },
    })
    expect(deleted).toEqual({ type: "deleted", info: { id: "sh_1", exitCode: null, status: "killed" } })

    expect(parseShellEvent({ type: "shell.restarted" })).toBeNull()
    expect(parseShellEvent(null)).toBeNull()
  })
})

describe("RPC handlers", () => {
  test("has a handler for every declared method", () => {
    const { broker } = createFakeBroker()
    const handlers = createRpcHandlers(broker)
    expect(Object.keys(handlers).sort()).toEqual([...EXPECTED_METHODS].sort())
    for (const name of EXPECTED_METHODS) expect(typeof (handlers as any)[name]).toBe("function")
  })

  test("release retries return the original outcome without repeating cleanup", async () => {
    const { broker } = createFakeBroker()
    const original = { ...TASK, status: "done" }
    let cleanups = 0
    broker.release = () => null
    broker.db.getTask = (id: string) => id === TASK.id ? original : null
    broker.cleanupTask = async () => ++cleanups

    const rpc = createRpcHandlers(broker)
    const input = { task_id: TASK.id, status: "failed" as const }
    expect(await rpc.release(input)).toEqual({ ok: true, task: original })
    expect(await rpc.release({ task_id: "missing" })).toEqual({ ok: false, task: null })
    const tool = createToolDefinitions(broker).find((definition) => definition.name === "release")!
    const result = await (tool.execute as any)(input, {})
    expect(result.output.ok).toBe(true)
    expect(result.output.task.status).toBe("done")
    expect(cleanups).toBe(0)
  })

  test("dispatches to the broker, converting ram_mb and mapping snake_case", async () => {
    const { broker, calls } = createFakeBroker()
    const handlers = createRpcHandlers(broker)

    const snapshot = await handlers.snapshot({ history_limit: 5 })
    expect(calls.snapshotLimits).toEqual([5])
    expect((snapshot as any).boxes.length).toBe(2)

    await handlers.register({ key: "mac", transport: "paired", ram_mb: 2048, tags: ["darwin"] })
    expect(calls.register).toHaveLength(1)
    expect(calls.register[0].key).toBe("mac")
    expect(calls.register[0].transport).toBe("paired")
    expect(calls.register[0].ram_bytes).toBe(2048 * 1024 * 1024)
    expect(calls.register[0].tags).toEqual(["darwin"])

    expect(await handlers.remove({ key: "mac" })).toEqual({ removed: true })
    expect(calls.remove).toEqual(["mac"])

    const pick = await handlers.pick({ title: "t", repos: [{ repo: "anomalyco/opencode" }], dry_run: true, grace_sec: 60 })
    expect((pick as any).ok).toBe(true)
    expect(calls.pick[0].repos).toEqual([{ repo: "anomalyco/opencode" }])
    expect(calls.pick[0].dry_run).toBe(true)
    expect(calls.pick[0].grace_sec).toBe(60)
    expect(calls.pick[0].ttl_sec).toBeUndefined()

    const ran = await handlers.run({ command: "echo hi", title: "smoke", wait_ms: 0 })
    expect((ran as any).ok).toBe(true)
    expect(calls.run[0].command).toBe("echo hi")
    expect(calls.run[0].title).toBe("smoke")
    expect(calls.run[0].wait_ms).toBe(0)

    await handlers.release({ task_id: "task-1", status: "failed", error: "boom" })
    expect(calls.release[0]).toEqual({ taskId: "task-1", opts: { status: "failed", error: "boom" } })

    const drained = await handlers.drain({ key: "mac", state: "draining" })
    expect((drained as any).ok).toBe(true)
    expect(calls.setState).toEqual([{ key: "mac", state: "draining" }])

    const missing = await handlers.drain({ key: "gone", state: "retired" })
    expect((missing as any).ok).toBe(false)

    const repos = await handlers.repos({ repo: "anomalyco/opencode" })
    expect(calls.listCheckouts.at(-1)).toEqual({ repo: "anomalyco/opencode" })
    expect((repos as any).boxes).toBe(1)
    expect((repos as any).repos).toHaveLength(1)
    expect((repos as any).repos[0].repo).toBe("anomalyco/opencode")

    const refreshed = await handlers.refresh({ box: "mac", repos: true, target_path: "/work" })
    expect(refreshed).toEqual({ probed: 3, errors: 1 })
    expect(calls.refresh[0]).toEqual({ boxKey: "mac", repos: true, targetPath: "/work" })

    const cleaned = await handlers.clean({ box: "mac", repo: "anomalyco/opencode", dry_run: true })
    expect((cleaned as any).dry_run).toBe(true)
    expect(calls.clean[0]).toEqual({ box: "mac", repo: "anomalyco/opencode", dry_run: true })
  })
})

describe("Code Mode tools", () => {
  test("defines all ten tools under the boxes namespace with codemode and JSON schemas", () => {
    const { broker } = createFakeBroker()
    const definitions = createToolDefinitions(broker)
    expect(definitions.map((definition) => definition.name)).toEqual(EXPECTED_TOOLS)
    for (const definition of definitions) {
      expect(definition.options).toEqual({ namespace: "boxes", codemode: true })
      expect(definition.description.length).toBeGreaterThan(20)
      expect(definition.input.type).toBe("object")
      expect(definition.input.additionalProperties).toBe(false)
      expect(definition.output).toEqual({ type: "object" })
      expect(typeof definition.execute).toBe("function")
    }

    // Tool inputs are the RPC schemas themselves, not copies that can drift.
    const definitionsByName = new Map(definitions.map((definition) => [definition.name, definition]))
    for (const method of ["register", "pick", "run", "release", "repos", "drain", "refresh", "clean"]) {
      expect(definitionsByName.get(method)?.input).toBe((BoxesRpc.methods as any)[method].input)
    }
    expect(definitionsByName.has("heartbeat")).toBe(false)
    expect(definitionsByName.get("pick")?.description.toLowerCase()).toContain("no heartbeat")
    expect(definitionsByName.get("list")?.description.toLowerCase()).toContain("no heartbeats")
  })

  test("pick accepts grace_sec and no longer accepts ttl_sec", () => {
    const pickInput = BoxesRpc.methods.pick.input
    expect(pickInput.properties.grace_sec.type).toBe("number")
    expect((pickInput.properties as any).ttl_sec).toBeUndefined()
    expect(pickInput.additionalProperties).toBe(false)
  })

  test("registers the namespace and every tool on a tools registry", () => {
    const { broker } = createFakeBroker()
    const namespaces: any[] = []
    const added: any[] = []
    const tools = {
      namespace: (input: any) => namespaces.push(input),
      add: (definition: any) => added.push(definition),
    }
    registerBoxesTools(tools, broker)
    expect(namespaces).toHaveLength(1)
    expect(namespaces[0].name).toBe("boxes")
    expect(namespaces[0].description).toContain("master")
    expect(added.map((definition) => definition.name)).toEqual(EXPECTED_TOOLS)
  })

  test("list returns compact live state and both output and content", async () => {
    const { broker, calls } = createFakeBroker()
    const list = createToolDefinitions(broker).find((definition) => definition.name === "list")!
    const result = await (list.execute as any)({ history_limit: 3 }, {})
    expect(calls.snapshotLimits).toEqual([3])
    expect(result.output.boxes).toHaveLength(2)
    const worker = result.output.boxes.find((box: any) => box.key === "mac")
    expect(worker.is_master).toBe(false)
    expect(worker.ram_free_bytes).toBe(20 * GIB)
    expect(worker.active_tasks).toBe(1)
    expect(worker.repo_count).toBe(2)
    expect(worker.load1).toBe(2.5)
    expect(worker.hung_tasks).toBe(0)
    expect(worker.needs_clean).toBe(false)
    expect(worker.size).toBe("large")
    expect(result.output.free_workers_by_size).toEqual({ small: 0, large: 1 })
    expect(worker.dirty_reason).toBe(null)
    expect(worker.tasks[0].id).toBe("task-1")
    expect(worker.tasks[0].hung).toBe(false)
    const master = result.output.boxes.find((box: any) => box.key === "local")
    expect(master.is_master).toBe(true)
    expect(result.content).toBe(JSON.stringify(result.output))
  })

  test("register converts ram_mb to ram_bytes", async () => {
    const { broker, calls } = createFakeBroker()
    const register = createToolDefinitions(broker).find((definition) => definition.name === "register")!
    const result = await (register.execute as any)(
      { key: "gpu", transport: "ssh", address: "box.example.ts.net", ram_mb: 4096, cores: 8, tags: ["linux"] },
      {},
    )
    expect(calls.register).toHaveLength(1)
    expect(calls.register[0].ram_bytes).toBe(4096 * 1024 * 1024)
    expect(calls.register[0].address).toBe("box.example.ts.net")
    expect(calls.register[0].tags).toEqual(["linux"])
    expect(result.output.ok).toBe(true)
    expect(result.content).toBe(JSON.stringify(result.output))
  })

  test("pick forwards the caller session and agent", async () => {
    const { broker, calls } = createFakeBroker()
    const pick = createToolDefinitions(broker).find((definition) => definition.name === "pick")!
    const result = await (pick.execute as any)(
      {
        title: "port feature",
        repos: [{ repo: "anomalyco/opencode", commit: "abcdef1", mode: "exclusive" }],
        size: "large",
      },
      { sessionID: "ses_abc", agent: "build" },
    )
    expect(calls.pick[0].caller_session).toBe("ses_abc")
    expect(calls.pick[0].caller_agent).toBe("build")
    expect(calls.pick[0].repos[0].commit).toBe("abcdef1")
    expect(calls.pick[0].size).toBe("large")
    expect(result.output.ok).toBe(true)
    expect(result.output.selected.box_key).toBe("mac")
    expect(result.output.selected.size).toBe("large")
    expect(result.output.task.id).toBe("task-1")
    expect(result.content).toBe(JSON.stringify(result.output))
  })

  test("run forwards the command, caller context and optional knobs", async () => {
    const { broker, calls } = createFakeBroker()
    const run = createToolDefinitions(broker).find((definition) => definition.name === "run")!
    const result = await (run.execute as any)(
      { command: "bun test", workdir: "/work/opencode", wait_ms: 250, grace_sec: 60, mode: "readonly" },
      { sessionID: "ses_run", agent: "build" },
    )
    expect(calls.run).toHaveLength(1)
    expect(calls.run[0].command).toBe("bun test")
    expect(calls.run[0].workdir).toBe("/work/opencode")
    expect(calls.run[0].wait_ms).toBe(250)
    expect(calls.run[0].grace_sec).toBe(60)
    expect(calls.run[0].mode).toBe("readonly")
    expect(calls.run[0].caller_session).toBe("ses_run")
    expect(calls.run[0].caller_agent).toBe("build")
    expect(result.output.ok).toBe(true)
    expect(result.output.exit_code).toBe(0)
    expect(result.output.output_tail).toBe("hello")
    expect(result.content).toBe(JSON.stringify(result.output))
  })

  test("release refreshes repos on the released box", async () => {
    const { broker, calls } = createFakeBroker()
    const release = createToolDefinitions(broker).find((definition) => definition.name === "release")!
    const result = await (release.execute as any)({ task_id: "task-1", status: "done" }, {})
    expect(calls.release[0]).toEqual({ taskId: "task-1", opts: { status: "done" } })
    expect(calls.refreshRepos).toEqual([{ boxKey: "mac", targetPath: undefined }])
    expect(result.output.ok).toBe(true)
    expect(result.content).toBe(JSON.stringify(result.output))
  })

  test("repos, drain, and refresh dispatch correctly", async () => {
    const { broker, calls } = createFakeBroker()
    const definitions = createToolDefinitions(broker)
    const byName = (name: string) => definitions.find((definition) => definition.name === name)!

    const repos = await (byName("repos").execute as any)({ box: "mac", repo: "anomalyco/other" }, {})
    expect(calls.listCheckouts.at(-1)).toEqual({ boxKey: "mac", repo: "anomalyco/other" })
    expect(repos.output.boxes).toBe(1)
    expect(repos.output.repos.map((repo: any) => repo.repo)).toEqual(["anomalyco/other"])
    expect(repos.output.repos[0].dirty).toBe(false)

    const drain = await (byName("drain").execute as any)({ key: "mac", state: "disabled" }, {})
    expect(calls.setState[0]).toEqual({ key: "mac", state: "disabled" })
    expect(drain.output.ok).toBe(true)

    const refresh = await (byName("refresh").execute as any)({ box: "mac", repos: true, target_path: "/work/repo" }, {})
    expect(calls.refresh[0]).toEqual({ boxKey: "mac", repos: true, targetPath: "/work/repo" })
    expect(refresh.output).toEqual({ probed: 3, errors: 1 })
    expect(refresh.content).toBe(JSON.stringify(refresh.output))

    const cleaned = await (byName("clean").execute as any)({ repo: "anomalyco/opencode", dry_run: false }, {})
    expect(calls.clean[0]).toEqual({ repo: "anomalyco/opencode", dry_run: false })
    expect(cleaned.output.dry_run).toBe(false)
    expect(cleaned.content).toBe(JSON.stringify(cleaned.output))
  })
})

describe("execute.before hook", () => {
  test("parses machine prefixes and ignores local and Windows drive paths", () => {
    expect(parseWorkdirBoxKey("worker-1:~/projects")).toBe("worker-1")
    expect(parseWorkdirBoxKey("mac:/Users/me")).toBe("mac")
    expect(parseWorkdirBoxKey("local:/work")).toBeUndefined()
    expect(parseWorkdirBoxKey("C:\\work")).toBeUndefined()
    expect(parseWorkdirBoxKey("/work/only")).toBeUndefined()
  })

  test("scopes shell commands for a machine workdir and leaves everything else alone", async () => {
    const { broker } = createFakeBroker()
    const wrapped: Array<{ boxKey: string; sessionId: string | undefined; command: string }> = []
    ;(broker as any).wrapShellCommandForSession = async (boxKey: string, sessionId: string | undefined, command: string) => {
      wrapped.push({ boxKey, sessionId, command })
      return "wrapped(" + command + ")"
    }

    const handlers: Record<string, (event: any, context?: any) => Promise<void>> = {}
    const ctx = {
      tool: {
        hook: (name: string, handler: any) => {
          handlers[name] = handler
          return () => {}
        },
      },
      sessionID: "ses_ctx",
    }

    const dispose = registerShellCommandHook(ctx, broker)
    expect(typeof dispose).toBe("function")
    const before = handlers["execute.before"]!

    const event = { tool: "shell", input: { workdir: "worker-1:~/projects", command: "echo hi" } }
    await before(event, { sessionID: "ses_owner" })
    expect(wrapped).toEqual([{ boxKey: "worker-1", sessionId: "ses_owner", command: "echo hi" }])
    expect(event.input.command).toBe("wrapped(echo hi)")

    // Local workdirs, other tools and malformed inputs never reach the broker.
    await before({ tool: "shell", input: { workdir: "local:/work", command: "echo local" } }, {})
    await before({ tool: "read", input: { workdir: "worker-1:~/projects", command: "echo read" } }, {})
    await before({ tool: "shell", input: { workdir: "worker-1:~/projects" } }, {})
    expect(wrapped).toHaveLength(1)

    // No hook API on older hosts: registration degrades to null, not a crash.
    expect(registerShellCommandHook({}, broker)).toBeNull()
  })
})

describe("queued waits end with their caller (#240)", () => {
  test("a queued pick hands the call's abort signal to the broker; a plain pick never reads it", async () => {
    const { broker, calls } = createFakeBroker()
    const pick = createToolDefinitions(broker).find((definition) => definition.name === "pick")!
    const controller = new AbortController()
    const queued = await pick.execute({ title: "t", queue: true }, { sessionID: "ses_a", signal: controller.signal })
    expect(calls.pickOrWait[0].opts.signal).toBe(controller.signal)
    expect((queued as any).output.wait_id).toBe("wait_1")

    let read = false
    await pick.execute({ title: "t" }, {
      sessionID: "ses_a",
      get signal() {
        read = true
        return controller.signal
      },
    })
    expect(read).toBe(false)
    expect(calls.pickOrWait).toHaveLength(1)
  })

  test("cancel_wait withdraws by id or defaults to the caller's session; release accepts a wait id", async () => {
    const { broker, calls } = createFakeBroker()
    const definitions = new Map(createToolDefinitions(broker).map((definition) => [definition.name, definition]))
    const byId = await definitions.get("cancel_wait")!.execute({ id: "wait_9" }, { sessionID: "ses_a" })
    expect((byId as any).output.ok).toBe(true)
    await definitions.get("cancel_wait")!.execute({}, { sessionID: "ses_a" })
    expect(calls.cancelWait).toEqual([{ id: "wait_9" }, { session_id: "ses_a" }])

    const released = await definitions.get("release")!.execute({ task_id: "wait_missing" }, {})
    expect((released as any).output.ok).toBe(false)
    expect(calls.release).toHaveLength(0)
    const handlers = createRpcHandlers(broker)
    expect(((await handlers.cancel_wait({ claim_key: "ck" })) as any).ok).toBe(true)
  })

  test("session end events are recognised in V2 and V1 shapes", () => {
    expect(parseSessionEndEvent({ type: "session.deleted", data: { sessionID: "ses_a" } })).toEqual({ type: "deleted", sessionId: "ses_a" })
    expect(parseSessionEndEvent({ type: "session.execution.interrupted", data: { sessionID: "ses_b" } })).toEqual({
      type: "interrupted",
      sessionId: "ses_b",
    })
    expect(parseSessionEndEvent({ type: "session.deleted", properties: { info: { id: "ses_c" } } })).toEqual({
      type: "deleted",
      sessionId: "ses_c",
    })
    expect(
      parseSessionEndEvent({ type: "session.execution.interrupted", data: { sessionID: "ses_b", reason: "user" } }),
    ).toEqual({ type: "interrupted", sessionId: "ses_b" })
    expect(
      parseSessionEndEvent({
        type: "session.execution.interrupted",
        data: { sessionID: "ses_b", reason: "superseded" },
      }),
    ).toEqual({ type: "interrupted", sessionId: "ses_b" })
    expect(
      parseSessionEndEvent({
        type: "session.execution.interrupted",
        data: { sessionID: "ses_b", reason: "inactivity" },
      }),
    ).toEqual({ type: "interrupted", sessionId: "ses_b" })
    // Shutdown keeps the session's execution claim for restart recovery.
    expect(
      parseSessionEndEvent({ type: "session.execution.interrupted", data: { sessionID: "ses_b", reason: "shutdown" } }),
    ).toBeNull()
    expect(parseSessionEndEvent({ type: "session.execution.succeeded", data: { sessionID: "ses_a" } })).toBeNull()
    expect(parseSessionEndEvent({ type: "shell.exited", data: { sessionID: "ses_a" } })).toBeNull()
  })

  test("pick and run forward wait_id and expose retryable reload metadata; RPC release withdraws wait ids", async () => {
    expect(BoxesRpc.methods.pick.input.properties.wait_id.type).toBe("string")
    expect(BoxesRpc.methods.run.input.properties.wait_id.type).toBe("string")

    const { broker, calls } = createFakeBroker()
    broker.pickOrWait = async (request: any, opts: any) => {
      calls.pickOrWait.push({ request, opts })
      return {
        ok: false,
        box: null,
        selected: null,
        task: null,
        reason: "broker stopped",
        ranked: [],
        excluded: [],
        wait_id: "wait_42",
        retryable: true,
        retry_until_ms: 123_456,
      }
    }
    broker.run = async (request: any, opts: any) => {
      calls.run.push({ request, opts })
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
        reason: "broker stopped",
        wait_id: "wait_43",
        retryable: true,
        retry_until_ms: 234_567,
      }
    }

    const definitions = new Map(createToolDefinitions(broker).map((definition) => [definition.name, definition]))
    const pickRes: any = await definitions
      .get("pick")!
      .execute({ title: "retry", queue: true, wait_id: "wait_42" }, { sessionID: "ses_a" })
    expect(calls.pickOrWait[0].request.wait_id).toBe("wait_42")
    expect(pickRes.output.wait_id).toBe("wait_42")
    expect(pickRes.output.retryable).toBe(true)
    expect(pickRes.output.retry_until_ms).toBe(123_456)

    const runRes: any = await definitions
      .get("run")!
      .execute({ command: "echo hi", queue: true, wait_id: "wait_43" }, { sessionID: "ses_a" })
    expect(calls.run[0].request.wait_id).toBe("wait_43")
    expect(runRes.output.wait_id).toBe("wait_43")
    expect(runRes.output.retryable).toBe(true)
    expect(runRes.output.retry_until_ms).toBe(234_567)

    const handlers = createRpcHandlers(broker)
    const withdrawn: any = await handlers.release({ task_id: "wait_9" })
    expect(withdrawn.ok).toBe(true)
    expect(withdrawn.task).toBeNull()
    expect(withdrawn.withdrawn).toHaveLength(1)
    expect(calls.release).toHaveLength(0)
  })

  test("plugin.setup single-Location stop-then-start reload preserves queue position and honors queueReconnectGraceMs", async () => {
    const dir = mkdtempSync(path.join(tmpdir(), "boxes-plugin-reload-"))
    const dbPath = path.join(dir, "fleet.db")
    const options = {
      dbPath,
      poll: false,
      boxesFile: path.join(dir, "missing-boxes.json"),
      serverUrl: "http://127.0.0.1:9",
      queueReconnectGraceMs: 12_000,
    }
    const boot = async () => {
      const tools = new Map<string, any>()
      const cleanup = await plugin.setup({
        options,
        tool: {
          transform: async (cb: any) => cb({ namespace: () => {}, add: (def: any) => tools.set(def.name, def) }),
        },
      })
      return { tools, cleanup }
    }
    try {
      const first = await boot()
      const waitingA = first.tools
        .get("pick")
        .execute({ title: "A", queue: true, queue_wait_ms: 60_000 }, { sessionID: "ses_a" })
      const beforeStop = Date.now()
      await first.cleanup()
      const stoppedA = await waitingA
      expect(stoppedA.output.ok).toBe(false)
      expect(stoppedA.output.reason).toBe("broker stopped")
      expect(stoppedA.output.retryable).toBe(true)
      expect(typeof stoppedA.output.wait_id).toBe("string")
      expect(stoppedA.output.retry_until_ms).toBeGreaterThanOrEqual(beforeStop + 11_000)
      expect(stoppedA.output.retry_until_ms).toBeLessThanOrEqual(Date.now() + 12_500)

      // Host activates the new plugin generation after closing the old scope.
      const second = await boot()
      const waitingB = second.tools
        .get("pick")
        .execute({ title: "B", queue: true, queue_wait_ms: 60_000 }, { sessionID: "ses_b" })
      const resumedA = second.tools
        .get("pick")
        .execute({ title: "A", queue: true, queue_wait_ms: 60_000, wait_id: stoppedA.output.wait_id }, { sessionID: "ses_a" })

      const listed = await second.tools.get("list").execute({ history_limit: 0 })
      expect(listed.output.wait_queue.map((entry: any) => [entry.title, entry.state])).toEqual([
        ["A", "attached"],
        ["B", "attached"],
      ])

      await second.cleanup()
      await Promise.all([waitingB, resumedA])
    } finally {
      rmSync(dir, { recursive: true, force: true })
    }
  })
})

describe("lease efficiency guidance and sizing stats surface", () => {
  test("guides agents toward boxes.run for standalone commands and explicit boxes.release for manual picks", () => {
    const { broker } = createFakeBroker()
    const namespaces: any[] = []
    const added: any[] = []
    registerBoxesTools(
      {
        namespace: (input: any) => namespaces.push(input),
        add: (definition: any) => added.push(definition),
      },
      broker,
    )
    const byName = new Map(added.map((definition) => [definition.name, definition]))

    const nsDesc = namespaces[0].description.toLowerCase()
    expect(nsDesc).toContain("boxes.run")
    expect(nsDesc).toContain("standalone")
    expect(nsDesc).toContain("boxes.release")

    const runDesc = byName.get("run")!.description.toLowerCase()
    expect(runDesc).toContain("preferred for standalone commands")
    expect(runDesc).toContain("immediately")
    expect(runDesc).toContain("boxes.pick")

    const pickDesc = byName.get("pick")!.description.toLowerCase()
    expect(pickDesc).toContain("prefer boxes.run")
    expect(pickDesc).toContain("multi-step")
    expect(pickDesc).toContain("boxes.release")
    expect(pickDesc).toContain("15-minute grace")

    const releaseDesc = byName.get("release")!.description.toLowerCase()
    expect(releaseDesc).toContain("explicitly")
    expect(releaseDesc).toContain("boxes.pick")
    expect(releaseDesc).toContain("grace")

    const graceDesc = BoxesRpc.methods.pick.input.properties.grace_sec.description.toLowerCase()
    expect(graceDesc).toContain("default 900")
    expect(graceDesc).toContain("boxes.release")

    const listDesc = byName.get("list")!.description.toLowerCase()
    expect(listDesc).toContain("sizing stats")
  })

  test("list and snapshot RPC forward clamped stats_window_hours and expose stats and created_at_ms", async () => {
    const { broker, calls } = createFakeBroker()
    const fakeStats = { window_ms: 3_600_000, queue: { count: 2 }, claims: { ended: 5 } }
    const list = createToolDefinitions(broker).find((definition) => definition.name === "list")!
    expect(list.input.properties.stats_window_hours.type).toBe("number")
    expect(BoxesRpc.methods.snapshot.input.properties.stats_window_hours.type).toBe("number")

    const withoutStats = await (list.execute as any)({ history_limit: 0 }, {})
    expect(withoutStats.output.stats).toBeNull()
    const worker = withoutStats.output.boxes.find((box: any) => box.key === "mac")
    expect(worker.tasks[0].created_at_ms).toBe(1_000)

    await (list.execute as any)({ stats_window_hours: 1 }, {})
    await (list.execute as any)({ stats_window_hours: 0 }, {})
    await (list.execute as any)({ stats_window_hours: 999 }, {})
    await (list.execute as any)({ stats_window_hours: -2 }, {})

    const handlers = createRpcHandlers(broker)
    await handlers.snapshot({ history_limit: 1, stats_window_hours: 6 })

    expect((calls as any).snapshotWindows).toEqual([
      undefined,
      3_600_000,
      0,
      TASK_RETENTION_MS,
      0,
      6 * 3_600_000,
    ])

    broker.getSnapshot = () => ({ ...SNAPSHOT, stats: fakeStats })
    const withStats = await (list.execute as any)({ stats_window_hours: 1 }, {})
    expect(withStats.output.stats).toEqual(fakeStats)
  })
})

describe("remote tool activity hooks and parsers", () => {
  test("parseMachinePathBoxKey matches OpenCode machine path rules", () => {
    expect(parseMachinePathBoxKey("worker-1:/work/a.ts")).toBe("worker-1")
    expect(parseMachinePathBoxKey("worker-1:~/a.ts")).toBe("worker-1")
    expect(parseMachinePathBoxKey("worker-1:~")).toBe("worker-1")
    expect(parseMachinePathBoxKey("worker-1:~\\a.ts")).toBe("worker-1")
    expect(parseMachinePathBoxKey("win-1:C:\\work\\a.ts")).toBe("win-1")
    expect(parseMachinePathBoxKey("win-1:C:/work/a.ts")).toBe("win-1")
    expect(parseMachinePathBoxKey("w1:/a")).toBe("w1")

    for (const ignored of [
      "local:/work/a.ts",
      "local:~/a.ts",
      "C:\\work\\a.ts",
      "C:/work/a.ts",
      "/work/a.ts",
      "./worker-1:/work/a.ts",
      "https://example.com/a.ts",
      "file:///tmp/a.ts",
      "worker-1://share/a.ts",
      "worker-1:\\\\server\\share",
      "worker-1:/\\a.ts",
      "worker-1:relative.txt",
      "worker-1:~other/a.ts",
      "worker-1:C:relative",
      "worker-1:",
      "wrk_abc123:/workspace/a.ts",
      "Worker-1:/work/a.ts",
      "1worker:/work/a.ts",
      "a:/work/a.ts",
    ]) {
      expect(parseMachinePathBoxKey(ignored)).toBeUndefined()
    }
  })

  test("extractRemoteToolBoxKeys handles edit, write, patch, and machine.copy endpoints", () => {
    expect(isRemoteActivityTool("edit")).toBe(true)
    expect(isRemoteActivityTool("write")).toBe(true)
    expect(isRemoteActivityTool("patch")).toBe(true)
    expect(isRemoteActivityTool("machine_copy")).toBe(true)
    expect(isRemoteActivityTool("machine.copy")).toBe(true)
    for (const other of ["read", "shell", "machine_list", "machine_move", "custom_edit", "copy", undefined]) {
      expect(isRemoteActivityTool(other)).toBe(false)
    }

    expect(extractRemoteToolBoxKeys("edit", { path: "worker-1:/work/a.ts", oldString: "a", newString: "b" })).toEqual([
      "worker-1",
    ])
    expect(extractRemoteToolBoxKeys("edit", { path: "/work/a.ts" })).toEqual([])
    expect(extractRemoteToolBoxKeys("write", { path: "worker-2:~/notes.md", content: "hi" })).toEqual(["worker-2"])
    expect(extractRemoteToolBoxKeys("write", { path: "local:/tmp/notes.md", content: "hi" })).toEqual([])
    expect(extractRemoteToolBoxKeys("write", null)).toEqual([])

    // machine.copy (both effective name and top-level qualified name) checks both endpoints.
    expect(
      extractRemoteToolBoxKeys("machine_copy", { from: "worker-1:/data/a.bin", to: "worker-2:~/b.bin" }),
    ).toEqual(["worker-1", "worker-2"])
    expect(extractRemoteToolBoxKeys("machine.copy", { from: "/tmp/a.bin", to: "worker-2:/data/a.bin" })).toEqual([
      "worker-2",
    ])
    expect(extractRemoteToolBoxKeys("machine_copy", { from: "worker-1:/data/a.bin", to: "local:~/a.bin" })).toEqual([
      "worker-1",
    ])
    expect(extractRemoteToolBoxKeys("machine_copy", { from: "worker-1:/a", to: "worker-1:/b" })).toEqual(["worker-1"])
    expect(extractRemoteToolBoxKeys("machine_copy", { from: "/tmp/a", to: "local:/tmp/b" })).toEqual([])

    // patch reads every hunk header and Move to destination while ignoring diff body lines.
    const patchText = [
      "<<'EOF'",
      "*** Begin Patch",
      "*** Add File: worker-1:/work/my file.ts",
      "+*** Add File: worker-9:/fake.ts",
      "+*** End Patch",
      "*** Move to: worker-8:/stray.ts",
      "*** Update File: worker-2:~/old.ts",
      "*** End of File",
      "*** Move to: worker-3:/work/new.ts",
      "@@",
      " *** Update File: worker-7:/context.ts",
      "-*** Delete File: worker-6:/removed.ts",
      "+ok",
      "*** Update File: /local/a.ts",
      "*** Move to: local:/local/b.ts",
      "@@",
      "-a",
      "+b",
      "*** Delete File: worker-1:/work/dup.ts",
      "*** Delete File: worker-4:/work/gone.ts",
      "*** End Patch",
      "*** Add File: worker-5:/after-end.ts",
      "EOF",
    ].join("\r\n")
    expect(extractRemoteToolBoxKeys("patch", { patchText })).toEqual(["worker-1", "worker-2", "worker-3", "worker-4"])
    expect(extractRemoteToolBoxKeys("patch", { patchText: "not a patch" })).toEqual([])
    expect(extractRemoteToolBoxKeys("read", { path: "worker-1:/work/a.ts" })).toEqual([])
  })

  test("parseToolEvent and parseJobEvent parse V2 and V1 payloads", () => {
    expect(
      parseToolEvent({
        type: "session.tool.success",
        data: { sessionID: "ses_1", assistantMessageID: "msg_1", id: "call_1", metadata: { jobID: "cm_1" } },
      }),
    ).toEqual({ type: "success", callId: "call_1", jobId: "cm_1" })
    expect(
      parseToolEvent({
        type: "session.tool.success",
        data: { sessionID: "ses_1", assistantMessageID: "msg_1", id: "call_2" },
      }),
    ).toEqual({ type: "success", callId: "call_2" })
    expect(
      parseToolEvent({
        type: "session.tool.failed",
        properties: { id: "call_3", error: { type: "aborted", message: "stopped" } },
      }),
    ).toEqual({ type: "failed", callId: "call_3" })
    expect(parseToolEvent({ type: "session.tool.called", data: { id: "call_4" } })).toBeNull()
    expect(parseToolEvent({ type: "session.tool.failed", data: {} })).toBeNull()

    expect(
      parseJobEvent({
        type: "experimental.job.updated",
        data: { info: { kind: "codemode", id: "cm_1", sessionID: "ses_1", status: "cancelled" } },
      }),
    ).toEqual({ jobId: "cm_1", status: "cancelled" })
    expect(
      parseJobEvent({
        type: "experimental.job.updated",
        data: { info: { kind: "codemode", id: "cm_2", sessionID: "ses_1", status: "running" } },
      }),
    ).toEqual({ jobId: "cm_2", status: "running" })
    expect(
      parseJobEvent({
        type: "experimental.job.updated",
        data: { info: { kind: "shell", id: "sh_1", sessionID: "ses_1", status: "cancelled" } },
      }),
    ).toBeNull()
    expect(
      parseJobEvent({
        type: "experimental.job.updated",
        data: { info: { kind: "codemode", id: "cm_3", status: "unknown" } },
      }),
    ).toBeNull()
  })

  test("registerToolHooks follows the async Promise<{ dispose }> contract and handles renames/errors", async () => {
    const { broker } = createFakeBroker()
    const begins: any[] = []
    const ends: any[] = []
    const execs: any[] = []
    const toolEvents: any[] = []
    const wrapped: any[] = []
    broker.wrapShellCommandForSession = async (boxKey: string, sessionId: string | undefined, command: string) => {
      wrapped.push({ boxKey, sessionId, command })
      return "wrapped(" + command + ")"
    }
    broker.beginToolActivity = async (info: any) => {
      begins.push(info)
      return ["tsk_1"]
    }
    broker.endToolActivity = async (info: any) => {
      ends.push(info)
      return ["tsk_1"]
    }
    broker.beginExecuteCall = (info: any) => execs.push(info)
    broker.handleToolEvent = (type: string, info: any) => toolEvents.push({ type, info })

    const registered: string[] = []
    const disposed: string[] = []
    const handlers: Record<string, (event: any) => Promise<void>> = {}
    const ctx = {
      sessionID: "ses_must_not_leak",
      tool: {
        hook: async (name: string, handler: any) => {
          if (name !== "execute.before" && name !== "execute.after") {
            throw new TypeError("unsupported hook " + name)
          }
          registered.push(name)
          handlers[name] = handler
          return {
            dispose: async () => {
              disposed.push(name)
            },
          }
        },
      },
    }

    const stop = await registerToolHooks(ctx, broker)
    expect(registered).toEqual(["execute.after", "execute.before"])
    expect(typeof stop).toBe("function")

    // Shell wrapping still works in the shared execute.before hook.
    const shellEvent = {
      tool: "shell",
      id: "call_sh",
      sessionID: "ses_owner",
      messageID: "msg_1",
      agent: "build",
      codemode: true,
      input: { workdir: "worker-1:~/work", command: "echo hi" },
    }
    await handlers["execute.before"]!(shellEvent)
    expect(shellEvent.input.command).toBe("wrapped(echo hi)")
    expect(wrapped).toEqual([{ boxKey: "worker-1", sessionId: "ses_owner", command: "echo hi" }])

    // Local edits and calls missing event.sessionID never reach the broker.
    await handlers["execute.before"]!({
      tool: "edit",
      id: "call_local",
      sessionID: "ses_owner",
      input: { path: "/work/a.ts" },
    })
    await handlers["execute.after"]!({
      tool: "edit",
      id: "call_local",
      sessionID: "ses_owner",
      input: { path: "/work/a.ts" },
      status: "completed",
      result: { content: [] },
    })
    await handlers["execute.before"]!({
      tool: "edit",
      id: "call_nosess",
      input: { path: "worker-1:/work/a.ts" },
    })
    expect(begins).toHaveLength(0)
    expect(ends).toHaveLength(0)

    // Outer execute + nested Code Mode machine_copy (with info) + error settlement.
    await handlers["execute.before"]!({
      tool: "execute",
      id: "call_exec",
      sessionID: "ses_owner",
      messageID: "msg_1",
      codemode: false,
      input: { code: "..." },
    })
    await handlers["execute.before"]!({
      tool: "machine_copy",
      info: { name: "copy", options: { namespace: "machine" } },
      id: "call_nested",
      sessionID: "ses_owner",
      messageID: "msg_1",
      codemode: true,
      input: { from: "worker-1:/a.bin", to: "worker-2:/b.bin" },
    })
    await handlers["execute.after"]!({
      tool: "machine_copy",
      info: { name: "copy", options: { namespace: "machine" } },
      id: "call_nested",
      sessionID: "ses_owner",
      messageID: "msg_1",
      codemode: true,
      input: { from: "worker-1:/a.bin", to: "worker-2:/b.bin" },
      status: "error",
      error: { message: "stream broken" },
    })
    await handlers["execute.after"]!({
      tool: "execute",
      id: "call_exec",
      sessionID: "ses_owner",
      messageID: "msg_1",
      codemode: false,
      input: { code: "..." },
      status: "completed",
      result: { content: [] },
    })
    expect(execs).toEqual([{ callId: "call_exec", sessionId: "ses_owner", messageId: "msg_1" }])
    expect(begins[0]).toEqual({
      callId: "call_nested",
      sessionId: "ses_owner",
      messageId: "msg_1",
      boxKeys: ["worker-1", "worker-2"],
      nested: true,
    })
    expect(ends[0]).toEqual({
      callId: "call_nested",
      sessionId: "ses_owner",
      boxKeys: ["worker-1", "worker-2"],
      refresh: true,
    })
    expect(toolEvents).toEqual([{ type: "success", info: { callId: "call_exec" } }])

    // Top-level machine.copy enters as "machine.copy" without info and settles as "machine_copy".
    await handlers["execute.before"]!({
      tool: "machine.copy",
      id: "call_top",
      sessionID: "ses_owner",
      messageID: "msg_2",
      codemode: true,
      input: { from: "/tmp/a.bin", to: "worker-1:/a.bin" },
    })
    await handlers["execute.after"]!({
      tool: "machine_copy",
      info: { name: "copy", options: { namespace: "machine" } },
      id: "call_top",
      sessionID: "ses_owner",
      messageID: "msg_2",
      codemode: true,
      input: { from: "/tmp/a.bin", to: "worker-1:/a.bin" },
      status: "completed",
      result: { content: [] },
    })
    expect(begins[1]).toMatchObject({ callId: "call_top", boxKeys: ["worker-1"], nested: false })
    expect(ends[1]).toMatchObject({ callId: "call_top", boxKeys: ["worker-1"], refresh: true })

    // A tracked call renamed by a later execute.before hook clears without refreshing.
    await handlers["execute.before"]!({
      tool: "write",
      id: "call_renamed",
      sessionID: "ses_owner",
      input: { path: "worker-1:/a.ts", content: "x" },
    })
    await handlers["execute.after"]!({
      tool: "echo",
      id: "call_renamed",
      sessionID: "ses_owner",
      input: { text: "x" },
      status: "completed",
      result: { content: [] },
    })
    expect(ends[2]).toEqual({ callId: "call_renamed", sessionId: "ses_owner", boxKeys: [], refresh: false })

    // An open call when the hook is disposed is settled before teardown completes.
    await handlers["execute.before"]!({
      tool: "edit",
      id: "call_open",
      sessionID: "ses_owner",
      input: { path: "worker-1:/a.ts" },
    })
    await stop!()
    await stop!()
    expect(ends[3]).toEqual({ callId: "call_open", refresh: true })
    expect(ends).toHaveLength(4)
    expect(disposed).toEqual(["execute.before", "execute.after"])
  })

  test("registerToolHooks degrades to one-shot refresh if execute.after fails and never throws", async () => {
    const { broker } = createFakeBroker()
    const begins: any[] = []
    broker.beginToolActivity = async (info: any) => {
      begins.push(info)
      throw new Error("boom")
    }
    const handlers: Record<string, (event: any) => Promise<void>> = {}
    const ctx = {
      tool: {
        hook: async (name: string, handler: any) => {
          if (name === "execute.after") throw new Error("no after hook")
          handlers[name] = handler
          return { dispose: async () => {} }
        },
      },
    }
    const stop = await registerToolHooks(ctx, broker)
    expect(typeof stop).toBe("function")
    await expect(
      handlers["execute.before"]!({
        tool: "edit",
        id: "call_1",
        sessionID: "ses_owner",
        input: { path: "worker-1:/a.ts" },
      }),
    ).resolves.toBeUndefined()
    expect(begins).toHaveLength(1)
    expect(begins[0].callId).toBeUndefined()
    await stop!()

    // execute.after also swallows broker failures so the host adapter never defects.
    broker.endToolActivity = async () => {
      throw new Error("after boom")
    }
    const afterHandlers: Record<string, (event: any) => Promise<void>> = {}
    const stop2 = await registerToolHooks(
      {
        tool: {
          hook: async (name: string, handler: any) => {
            afterHandlers[name] = handler
            return { dispose: async () => {} }
          },
        },
      },
      broker,
    )
    await expect(
      afterHandlers["execute.after"]!({
        tool: "edit",
        id: "call_2",
        sessionID: "ses_owner",
        input: { path: "worker-1:/a.ts" },
        status: "error",
        error: { message: "failed" },
      }),
    ).resolves.toBeUndefined()
    await stop2!()
    expect(await registerToolHooks({}, broker)).toBeNull()
  })

  test("plugin.setup awaits async tool hooks, wires tool/job events, and disposes on cleanup", async () => {
    const dir = mkdtempSync(path.join(tmpdir(), "boxes-setup-"))
    const dbPath = path.join(dir, "fleet.db")
    const registered: string[] = []
    const disposed: string[] = []
    const hooks: Record<string, (event: any) => Promise<void>> = {}
    const queue: unknown[] = []
    let wake: (() => void) | null = null
    let endStream = false
    const pushEvent = (event: unknown) => {
      queue.push(event)
      wake?.()
      wake = null
    }
    const stream = {
      async *[Symbol.asyncIterator]() {
        while (!endStream) {
          if (queue.length === 0) {
            await new Promise<void>((resolve) => (wake = resolve))
            continue
          }
          yield queue.shift()
        }
      },
    }
    try {
      const cleanup = await plugin.setup({
        options: { dbPath, poll: false },
        event: {
          subscribe: () => stream,
        },
        tool: {
          transform: async () => ({ dispose: async () => {} }),
          hook: async (name: string, handler: any) => {
            await Promise.resolve()
            registered.push(name)
            hooks[name] = handler
            return {
              dispose: async () => {
                await Promise.resolve()
                disposed.push(name)
              },
            }
          },
        },
      })
      expect(registered).toEqual(["execute.after", "execute.before"])

      // Seed a live manual lease and confirm session.tool.failed clears its hold via the event stream.
      const { __sharedBrokerRegistryForTests } = await import("./poller.ts")
      const shared = __sharedBrokerRegistryForTests().get(path.resolve(dbPath))!.broker
      const box = shared.db.registerBox({ key: "worker-1", transport: "paired" })
      const task = shared.db.claimTask({
        boxId: box.id,
        title: "t",
        ownerSession: "ses_owner",
        graceSec: 60,
        nowMs: Date.now() - 1_000,
      }).task
      await hooks["execute.before"]!({
        tool: "edit",
        id: "call_stream",
        sessionID: "ses_owner",
        input: { path: "worker-1:/work/a.ts" },
      })
      const afterStart = shared.db.getTask(task.id)!.heartbeat_at_ms
      await Bun.sleep(5)
      pushEvent({ type: "session.tool.failed", data: { sessionID: "ses_owner", id: "call_stream" } })
      pushEvent({
        type: "experimental.job.updated",
        data: { info: { kind: "codemode", id: "cm_unused", sessionID: "ses_owner", status: "cancelled" } },
      })
      await Bun.sleep(10)
      expect(shared.db.getTask(task.id)!.heartbeat_at_ms).toBeGreaterThan(afterStart)
      // Already settled by the event stream: a late endToolActivity is a no-op.
      expect(await shared.endToolActivity!({ callId: "call_stream", sessionId: "ses_owner", boxKeys: ["worker-1"] })).toEqual([])

      endStream = true
      wake?.()
      await cleanup()
      expect(disposed).toEqual(["execute.before", "execute.after"])
      expect(__sharedBrokerRegistryForTests().has(path.resolve(dbPath))).toBe(false)
    } finally {
      endStream = true
      wake?.()
      rmSync(dir, { recursive: true, force: true })
    }
  })
})
