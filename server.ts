/**
 * OpenCode V2 server plugin entrypoint for the boxes fleet.
 *
 * Hard rule: no runtime imports of `@opencode/plugin` or `effect`. The published OpenCode binary does not
 * provide them to external local plugins, so this file uses only Node/Bun built-ins, relative imports, and
 * plain JSON Schemas. `ctx.rpc.register` accepts the plain `{ id, methods, events }` object from `rpc.ts`.
 *
 * Everything stateful lives behind `FleetBroker` (server/poller.ts): this file wires the RPC, the `shell.*`
 * event subscriber, and ten compact `boxes.*` Code Mode tools onto it. Leases have no heartbeat: a shell's
 * lifetime is the lease.
 */
import type { FleetBroker, ShellEventInfo } from "./server/poller.ts"
import type {
  BoxRow,
  BoxState,
  CleanRequest,
  PickRequest,
  PluginOptions,
  RegisterBoxInput,
  RunRequest,
  RunResult,
  TaskRow,
} from "./server/types.ts"
import { BoxesRpc } from "./server/rpc.ts"
import { TASK_RETENTION_MS, classifyBoxSize } from "./server/types.ts"

const NAMESPACE = "boxes"
const NAMESPACE_DESCRIPTION =
  "Track registered worker boxes, live load, active task leases, and checked-out git repos/commits. " +
  "Never assigns tasks to the master box. Prefer boxes.run for standalone commands (it releases the lease " +
  "immediately on exit); use boxes.pick only for multi-step manual workflows and call boxes.release " +
  "explicitly as soon as the workflow ends."
const CHANGE_DEBOUNCE_MS = 250

export type { FleetBroker }

/** The ten `boxes.*` Code Mode tool definitions, bound to one broker. */
export function createToolDefinitions(broker: FleetBroker) {
  return [
    {
      name: "list",
      description:
        "One owner view of every box: live status, connection, load, free RAM, needs_clean, active claims " +
        "(owner session and title, kind, lease_kind, claimed_sec, idle_sec, grace_remaining_sec, hung), " +
        "the fair waiting queue, and queue wait and claim/idle sizing stats (overall and by size). " +
        "Leases have no heartbeats: one lasts while the owner's or a subagent's shells, or OPENCODE_TASK_ID processes, run.",
      options: { namespace: NAMESPACE, codemode: true },
      input: {
        type: "object",
        properties: {
          history_limit: { type: "number", description: "Load samples to include per box (default 240, 0 for none)." },
          stats_window_hours: {
            type: "number",
            description: "Lookback window in hours for queue wait and claim/idle sizing stats (default 24, max 168, 0 for live only).",
          },
        },
        additionalProperties: false,
      },
      output: { type: "object" },
      execute: async (input: any) => {
        const result = await listBoxes(broker, input?.history_limit, input?.stats_window_hours)
        return { output: result, content: JSON.stringify(result) }
      },
    },

    {
      name: "register",
      description:
        "Manually register or update a worker box (paired or ssh), with tags, slots, scan roots, and its capacity.",
      options: { namespace: NAMESPACE, codemode: true },
      input: BoxesRpc.methods.register.input,
      output: { type: "object" },
      execute: async (input: any) => {
        const box = broker.register(toRegisterInput(input))
        const result = { ok: true, box: compactBoxRow(box) }
        return { output: result, content: JSON.stringify(result) }
      },
    },

    {
      name: "pick",
      description:
        "Atomically pick and claim the fastest non-master worker box for a manual multi-step workflow " +
        "(several commands or background processes that must persist across commands); never selects the master. " +
        "Prefer boxes.run instead for a standalone command: boxes.run releases immediately on exit with no idle " +
        "grace hold. When using boxes.pick, always call boxes.release explicitly as soon as the workflow " +
        "finishes, fails, or is cancelled rather than leaving the box idle through the 15-minute grace window " +
        "(which is only a safety net between commands). " +
        "No heartbeat is needed: the lease is held automatically while the owner's or a subagent's shells, or " +
        "OPENCODE_TASK_ID processes, run, and released after a 15-minute grace once idle. " +
        "Long work (kind hunt/long/campaign/fuzz/soak/benchmark, long: true, or est_duration_min >= 15) leaves the " +
        "reserved free workers for short work. Pass queue: true (or queue_wait_ms, alias wait_ms) to wait in the " +
        "fair queue instead of failing when no box is free. The wait ends when the call is aborted (its job " +
        "cancelled) or withdrawn with boxes.cancel_wait; a queued pick pinned with box waits for that box only, " +
        "even while others are free. If a broker reload stops a queued wait before claiming, it returns " +
        "ok: false, retryable: true with wait_id and retry_until_ms; retry before retry_until_ms with the same " +
        "placement parameters and wait_id (or the same claim_key, which also survives a hard restart) to keep " +
        "your queue position. Use dry_run to inspect the ranking without claiming. " +
        "A pinned pick (box: \"worker-1\") whose size or est_cores/est_ram_mb exceeds that box's hardware fails " +
        "fast and is never queued: it returns ok: false, unsatisfiable: true, and a reason naming the box's real " +
        "cores and RAM. " +
        "size defaults to \"small\" (4 vCPU, 8 GB): agent edits, light tests, docs, single renders. Ask for " +
        "\"large\" (8 vCPU, 16 GB; also inferred when est_cores > 4 or est_ram_mb > 6000): Rust/cargo and Swift " +
        "builds, Tear campaigns, database (mysqld/clickhouse) validations, big browser/screenshot batches, " +
        "anything needing more than 4 cores or 6 GB RAM.",
      options: { namespace: NAMESPACE, codemode: true },
      input: BoxesRpc.methods.pick.input,
      output: { type: "object" },
      execute: async (input: any, context: any) => {
        const request: any = toPickRequest(input)
        if (request.queue_wait_ms === undefined && typeof input?.wait_ms === "number") {
          request.queue_wait_ms = input.wait_ms
        }
        request.caller_session = context?.sessionID ?? request.caller_session
        request.caller_agent = context?.agent ?? request.caller_agent
        const queued = request.queue === true || (request.queue_wait_ms ?? 0) > 0
        // The call's abort signal ends the queued wait: a cancelled job or a
        // stopped agent never leaves a waiter behind.
        const picked =
          queued && typeof broker.pickOrWait === "function"
            ? await broker.pickOrWait(request, { signal: callSignal(context) })
            : broker.pick(request)
        const result = compactPickResult(picked)
        return { output: result, content: JSON.stringify(result) }
      },
    },

    {
      name: "run",
      description:
        "Preferred for standalone commands (a single build, test, check, or script): pick a worker box, start a " +
        "shell command there, briefly wait for short commands, and release the lease immediately when the shell " +
        "exits (no idle grace window; no manual boxes.release needed unless stopping early or clearing a hung run). " +
        "Use boxes.pick only when multiple commands or background processes must share one lease. " +
        "Returns exit code and an output tail when it finishes, or the running shell id and task id (still " +
        "released automatically when that shell exits). " +
        "wait_ms is the command-exit wait; queue / queue_wait_ms wait in the fair queue for a box, and " +
        "long / est_duration_min mark long work that leaves reserved capacity for short work. " +
        "If a broker reload stops a queued wait before claiming a box or starting a shell, it returns " +
        "ok: false, retryable: true with wait_id and retry_until_ms; retry before retry_until_ms with the same " +
        "placement parameters and wait_id (or the same claim_key) to keep your queue position. " +
        "A pinned run whose size or est_cores/est_ram_mb exceeds the pinned box's hardware fails fast " +
        "(ok: false, unsatisfiable: true, never queued) with the box's real cores and RAM. " +
        "size defaults to \"small\" (4 vCPU, 8 GB): agent edits, light tests, docs, single renders. Ask for " +
        "\"large\" (8 vCPU, 16 GB; also inferred when est_cores > 4 or est_ram_mb > 6000): Rust/cargo and Swift " +
        "builds, Tear campaigns, database (mysqld/clickhouse) validations, big browser/screenshot batches, " +
        "anything needing more than 4 cores or 6 GB RAM.",
      options: { namespace: NAMESPACE, codemode: true },
      input: BoxesRpc.methods.run.input,
      output: { type: "object" },
      execute: async (input: any, context: any) => {
        const request = toRunRequest(input)
        request.caller_session = context?.sessionID ?? request.caller_session
        request.caller_agent = context?.agent ?? request.caller_agent
        const queued = request.queue === true || (request.queue_wait_ms ?? 0) > 0
        const result = compactRunResult(
          await broker.run(request, queued ? { signal: callSignal(context) } : undefined),
        )
        return { output: result, content: JSON.stringify(result) }
      },
    },

    {
      name: "release",
      description:
        "Release a claimed task as done, failed, or cancelled, then refresh the git commits on that box. " +
        "Always call this explicitly as soon as a manual boxes.pick workflow finishes, fails, or is abandoned " +
        "so the box is cleaned and freed immediately instead of sitting idle through the 15-minute grace window. " +
        "Also accepts a queued wait id (wait_…) to withdraw it.",
      options: { namespace: NAMESPACE, codemode: true },
      input: BoxesRpc.methods.release.input,
      output: { type: "object" },
      execute: async (input: any) => {
        const id = String(input.task_id)
        if (id.startsWith("wait_") && typeof broker.cancelWait === "function") {
          const withdrawn = broker.cancelWait({ id })
          const result = { ok: withdrawn.length > 0, task: null, withdrawn }
          return { output: result, content: JSON.stringify(result) }
        }
        const task = broker.release(id, {
          ...(input.status !== undefined ? { status: input.status } : {}),
          ...(input.error !== undefined ? { error: input.error } : {}),
        })
        if (task) {
          // Rule 6: wait for the lease-end sweep so an explicit release comes
          // back with the box already clean and ready to pick again.
          await broker.cleanupTask?.(task.box_key, task.id).catch(() => false)
          try {
            await broker.refreshRepos(task.box_key)
          } catch {
            /* the lease is released either way; a failed refresh just leaves old commits */
          }
        }
        // A retry returns the original outcome without scheduling cleanup again.
        const outcome = task ?? broker.db.getTask(id)
        const result = { ok: outcome !== null, task: outcome ? compactTask(outcome) : null }
        return { output: result, content: JSON.stringify(result) }
      },
    },

    {
      name: "cancel_wait",
      description:
        "Withdraw queued boxes.pick / boxes.run waits from the fair queue: by wait id (boxes.list wait_queue[].id, " +
        "or wait_id on a pick result), by the pick's claim_key, or by session_id. With no argument it withdraws " +
        "every wait owned by the calling session. The waiting call returns ok: false at once; no lease is touched. " +
        "Aborting the call that queued (cancelling its job) withdraws its wait too.",
      options: { namespace: NAMESPACE, codemode: true },
      input: BoxesRpc.methods.cancel_wait.input,
      output: { type: "object" },
      execute: async (input: any, context: any) => {
        const result = cancelWaits(broker, input, context?.sessionID)
        return { output: result, content: JSON.stringify(result) }
      },
    },

    {
      name: "repos",
      description:
        "Query checked-out git repos, worktrees, branches, HEAD commits, and dirty flags across boxes.",
      options: { namespace: NAMESPACE, codemode: true },
      input: BoxesRpc.methods.repos.input,
      output: { type: "object" },
      execute: async (input: any) => {
        const result = collectRepos(broker, input)
        return { output: result, content: JSON.stringify(result) }
      },
    },

    {
      name: "drain",
      description: "Set a box's state to active, draining, disabled, or retired.",
      options: { namespace: NAMESPACE, codemode: true },
      input: BoxesRpc.methods.drain.input,
      output: { type: "object" },
      execute: async (input: any) => {
        const box = broker.setState(String(input.key), input.state as BoxState)
        const result = { ok: box !== null, box: box ? compactBoxRow(box) : null }
        return { output: result, content: JSON.stringify(result) }
      },
    },

    {
      name: "refresh",
      description: "Trigger an immediate load probe, optionally also the repo probe, for one box or all of them.",
      options: { namespace: NAMESPACE, codemode: true },
      input: BoxesRpc.methods.refresh.input,
      output: { type: "object" },
      execute: async (input: any) => {
        const result = await broker.refresh({
          ...(input?.box !== undefined ? { boxKey: input.box } : {}),
          ...(input?.repos !== undefined ? { repos: input.repos } : {}),
          ...(input?.target_path !== undefined ? { targetPath: input.target_path } : {}),
        })
        const output = { probed: result.probed, errors: result.errors }
        return { output, content: JSON.stringify(output) }
      },
    },

    {
      name: "clean",
      description:
        "Plan or run managed worktree GC on worker boxes. dry_run defaults to true; pass dry_run: false to delete. " +
        "Never removes master boxes, active locks, or worktrees with a running process.",
      options: { namespace: NAMESPACE, codemode: true },
      input: BoxesRpc.methods.clean.input,
      output: { type: "object" },
      execute: async (input: any) => {
        const result = await broker.clean(toCleanRequest(input))
        return { output: result, content: JSON.stringify(result) }
      },
    },
  ]
}

/** The ten RPC handlers, one per `BoxesRpc.methods` entry. */
export function createRpcHandlers(broker: FleetBroker) {
  return {
    snapshot: async (input: any) => {
      const statsWindowMs = toStatsWindowMs(input?.stats_window_hours)
      return typeof broker.snapshotWithTitles === "function"
        ? broker.snapshotWithTitles(input?.history_limit, statsWindowMs)
        : broker.getSnapshot(input?.history_limit, statsWindowMs)
    },
    register: async (input: any) => broker.register(toRegisterInput(input)),
    remove: async (input: any) => ({ removed: broker.remove(String(input.key)) }),
    pick: async (input: any, context?: any) => {
      const request: any = toPickRequest(input)
      if (request.queue_wait_ms === undefined && typeof input?.wait_ms === "number") {
        request.queue_wait_ms = input.wait_ms
      }
      const queued = request.queue === true || (request.queue_wait_ms ?? 0) > 0
      // A dropped RPC connection aborts the call: its waiter leaves the queue.
      return queued && typeof broker.pickOrWait === "function"
        ? broker.pickOrWait(request, { signal: callSignal(context) })
        : broker.pick(request)
    },
    run: async (input: any, context?: any) => broker.run(toRunRequest(input), { signal: callSignal(context) }),
    cancel_wait: async (input: any) => cancelWaits(broker, input, undefined),
    release: async (input: any) => {
      const id = String(input.task_id)
      if (id.startsWith("wait_") && typeof broker.cancelWait === "function") {
        const withdrawn = broker.cancelWait({ id })
        return { ok: withdrawn.length > 0, task: null, withdrawn }
      }
      const task = broker.release(id, {
        ...(input.status !== undefined ? { status: input.status } : {}),
        ...(input.error !== undefined ? { error: input.error } : {}),
      })
      // Rule 6: an explicit release also waits for the cleanup to finish so the
      // caller sees a box that is already safe to re-pick.
      if (task) await broker.cleanupTask?.(task.box_key, task.id).catch(() => false)
      const outcome = task ?? broker.db.getTask(id)
      return { ok: outcome !== null, task: outcome }
    },
    drain: async (input: any) => {
      const box = broker.setState(String(input.key), input.state as BoxState)
      return { ok: box !== null, box }
    },
    repos: async (input: any) => collectRepos(broker, input),
    refresh: (input: any) =>
      broker.refresh({
        ...(input?.box !== undefined ? { boxKey: input.box } : {}),
        ...(input?.repos !== undefined ? { repos: input.repos } : {}),
        ...(input?.target_path !== undefined ? { targetPath: input.target_path } : {}),
      }),
    clean: async (input: any) => broker.clean(toCleanRequest(input)),
  }
}

/** Adds the namespace and all ten tools to a Code Mode tools registry. */
export function registerBoxesTools(tools: any, broker: FleetBroker): void {
  tools.namespace?.({ name: NAMESPACE, description: NAMESPACE_DESCRIPTION })
  for (const definition of createToolDefinitions(broker)) tools.add(definition)
}

/** Machine prefix of a shell workdir such as `worker-1:~/projects`; `local` is never leased. */
export function parseWorkdirBoxKey(workdir: string): string | undefined {
  const match = workdir.match(/^([^/:\\]+):/)
  if (!match) return undefined
  const key = match[1].trim()
  if (!key || key === "local") return undefined
  // A single letter is a Windows drive, not a paired machine id.
  if (/^[A-Za-z]$/.test(key)) return undefined
  return key
}

const MACHINE_NAME_RE = /^[a-z][a-z0-9-]{1,62}$/
const ROOTED_MACHINE_PATH_RE = /^(?:\/|~(?:$|[\\/])|[A-Za-z]:[\\/])/
const PATCH_ADD = "*** Add File: "
const PATCH_DELETE = "*** Delete File: "
const PATCH_UPDATE = "*** Update File: "
const PATCH_MOVE = "*** Move to: "
const MAX_TRACKED_HOOK_CALLS = 1_000

/**
 * Machine prefix of an OpenCode file path (`worker-1:/work/a`, `worker-1:~/a`,
 * `win-1:C:\a`), matching OpenCode's `parseMachinePath` / `EnvironmentPath.parse`.
 * Excludes `local:`, workspace ids (`wrk_...`), URLs, UNC/device paths, bare
 * Windows drives, and unrooted relative paths such as `foo:bar.txt`.
 */
export function parseMachinePathBoxKey(value: string): string | undefined {
  if (typeof value !== "string") return undefined
  const colon = value.indexOf(":")
  if (colon <= 1) return undefined
  const machine = value.slice(0, colon)
  const rest = value.slice(colon + 1)
  if (machine === "local" || /^[\\/]{2}/.test(rest)) return undefined
  if (!MACHINE_NAME_RE.test(machine) || !ROOTED_MACHINE_PATH_RE.test(rest)) return undefined
  return machine
}

/**
 * Target file paths inside an OpenCode `patch` tool payload, including optional
 * `*** Move to:` destinations. Only column-0 headers inside `*** Begin Patch`
 * ... `*** End Patch` are read so diff lines (` `, `+`, `-`) never match.
 */
function extractPatchPaths(patchText: string): string[] {
  const paths: string[] = []
  let inPatch = false
  let expectMove = false
  for (const rawLine of patchText.split("\n")) {
    const line = rawLine.endsWith("\r") ? rawLine.slice(0, -1) : rawLine
    const trimmedEnd = line.trimEnd()
    if (!inPatch) {
      if (line.trim() === "*** Begin Patch") inPatch = true
      continue
    }
    if (trimmedEnd === "*** End Patch") break
    if (expectMove) {
      if (trimmedEnd === "*** End of File") continue
      expectMove = false
      if (trimmedEnd.startsWith(PATCH_MOVE)) {
        const movePath = trimmedEnd.slice(PATCH_MOVE.length).trim()
        if (movePath) paths.push(movePath)
        continue
      }
    }
    if (trimmedEnd.startsWith(PATCH_ADD)) {
      const target = trimmedEnd.slice(PATCH_ADD.length).trim()
      if (target) paths.push(target)
    } else if (trimmedEnd.startsWith(PATCH_DELETE)) {
      const target = trimmedEnd.slice(PATCH_DELETE.length).trim()
      if (target) paths.push(target)
    } else if (trimmedEnd.startsWith(PATCH_UPDATE)) {
      const target = trimmedEnd.slice(PATCH_UPDATE.length).trim()
      if (target) paths.push(target)
      expectMove = true
    }
  }
  return paths
}

/**
 * Whether `event.tool` names a remote file/transfer tool tracked for manual
 * lease activity. OpenCode passes the effective name `machine_copy` for Code
 * Mode and direct calls, and the raw qualified name `machine.copy` to
 * `execute.before` when a Code Mode tool is called at the top level.
 */
export function isRemoteActivityTool(tool: unknown): boolean {
  return (
    tool === "edit" ||
    tool === "write" ||
    tool === "patch" ||
    tool === "machine_copy" ||
    tool === "machine.copy"
  )
}

/**
 * Unique non-local worker box keys targeted by `edit`, `write`, `patch`, or
 * `machine.copy` (both `from` and `to` endpoints, and every patch hunk path
 * plus `Move to` destination).
 */
export function extractRemoteToolBoxKeys(tool: unknown, input: unknown): string[] {
  if (!isRemoteActivityTool(tool) || !input || typeof input !== "object") return []
  const record = input as Record<string, unknown>
  let candidates: unknown[]
  if (tool === "edit" || tool === "write") {
    candidates = [record.path]
  } else if (tool === "patch") {
    candidates = typeof record.patchText === "string" ? extractPatchPaths(record.patchText) : []
  } else {
    candidates = [record.from, record.to]
  }
  const seen = new Set<string>()
  for (const candidate of candidates) {
    if (typeof candidate !== "string") continue
    const key = parseMachinePathBoxKey(candidate)
    if (key) seen.add(key)
  }
  return [...seen]
}

function toHookDisposer(subscription: any): (() => Promise<void> | void) | null {
  if (typeof subscription === "function") return subscription
  if (subscription && typeof subscription.dispose === "function") {
    return () => subscription.dispose()
  }
  if (subscription && typeof subscription.unsubscribe === "function") {
    return () => subscription.unsubscribe()
  }
  return null
}

function trackBounded(set: Set<string>, id: string): void {
  set.delete(id)
  set.add(id)
  while (set.size > MAX_TRACKED_HOOK_CALLS) {
    const oldest = set.values().next().value
    if (oldest === undefined) break
    set.delete(oldest)
  }
}

async function scopeShellBefore(event: any, hookContext: any, ctx: any, broker: FleetBroker): Promise<void> {
  const workdir = event.input?.workdir
  const command = event.input?.command
  if (typeof workdir !== "string" || typeof command !== "string") return
  const boxKey = parseWorkdirBoxKey(workdir)
  if (!boxKey) return
  if (typeof broker.wrapShellCommandForSession !== "function") return
  const context = hookContext ?? event.context ?? ctx
  const sessionID = event.sessionID ?? context?.sessionID
  event.input.command = await broker.wrapShellCommandForSession(boxKey, sessionID, command)
}

/**
 * Scope plain `tools.shell({ workdir: "worker-N:..." })` commands to the
 * active manual claim's task, so a picked lease's cgroup/Docker labels cover
 * every command the session runs. Returns a disposer, or null when the host
 * exposes no `ctx.tool.hook` (older builds) or registration fails.
 */
export function registerShellCommandHook(ctx: any, broker: FleetBroker): (() => void) | null {
  if (typeof ctx?.tool?.hook !== "function") return null
  try {
    const subscription: any = ctx.tool.hook("execute.before", async (event: any, hookContext?: any) => {
      try {
        if (!event || event.tool !== "shell") return
        await scopeShellBefore(event, hookContext, ctx, broker)
      } catch (error) {
        warn(`couldn't scope a shell command: ${error}`)
      }
    })
    if (subscription && typeof subscription.then === "function") {
      return () => {
        void Promise.resolve(subscription)
          .then((resolved) => toHookDisposer(resolved)?.())
          .catch(() => {})
      }
    }
    const dispose = toHookDisposer(subscription)
    return dispose
      ? () => {
          void Promise.resolve(dispose()).catch(() => {})
        }
      : null
  } catch (error) {
    warn(`couldn't hook execute.before: ${error}`)
    return null
  }
}

/**
 * Register the OpenCode V2 `execute.before` and `execute.after` tool hooks
 * (awaiting `Promise<{ dispose }>` registrations as well as sync disposers):
 * - scopes remote `shell` calls to the active manual lease's task slice;
 * - tracks remote `edit`, `write`, `patch`, and `machine.copy` calls (both
 *   endpoints) so matching manual leases stay held while in flight and refresh
 *   their grace window on start, completion, and error.
 *
 * `execute.after` is registered first; in-flight holds are only started when
 * it succeeds so a missing end hook can never pin a lease. Neither callback
 * ever throws, since rejecting `execute.before` rejects the user's tool call
 * and rejecting `execute.after` defects in the host adapter.
 */
export async function registerToolHooks(ctx: any, broker: FleetBroker): Promise<(() => Promise<void>) | null> {
  if (typeof ctx?.tool?.hook !== "function") return null

  const startedCallIds = new Set<string>()
  const startedExecuteIds = new Set<string>()
  let disposed = false
  let afterRegistered = false
  let disposeAfter: (() => Promise<void> | void) | null = null
  let disposeBefore: (() => Promise<void> | void) | null = null

  try {
    const subscription = await ctx.tool.hook("execute.after", async (event: any) => {
      try {
        if (!event || typeof event !== "object") return
        const callId = typeof event.id === "string" && event.id ? event.id : undefined
        if (event.tool === "execute" || (callId && startedExecuteIds.has(callId))) {
          if (callId) {
            startedExecuteIds.delete(callId)
            broker.handleToolEvent?.(event.status === "error" ? "failed" : "success", { callId })
          }
          if (event.tool === "execute" && !(callId && startedCallIds.has(callId))) return
        }
        const wasTracked = callId ? startedCallIds.delete(callId) : false
        const isRemote = isRemoteActivityTool(event.tool)
        if (!isRemote && !wasTracked) return
        const boxKeys = isRemote ? extractRemoteToolBoxKeys(event.tool, event.input) : []
        if (!wasTracked && boxKeys.length === 0) return
        if (typeof broker.endToolActivity !== "function") return
        const sessionId = typeof event.sessionID === "string" && event.sessionID ? event.sessionID : undefined
        await broker.endToolActivity({
          ...(callId ? { callId } : {}),
          ...(sessionId ? { sessionId } : {}),
          boxKeys,
          refresh: isRemote,
        })
      } catch (error) {
        warn(`couldn't finish remote tool activity: ${error}`)
      }
    })
    afterRegistered = true
    disposeAfter = toHookDisposer(subscription)
  } catch (error) {
    warn(`couldn't hook execute.after: ${error}`)
  }

  let beforeRegistered = false
  try {
    const subscription = await ctx.tool.hook("execute.before", async (event: any, hookContext?: any) => {
      try {
        if (!event || typeof event !== "object") return
        if (event.tool === "shell") {
          await scopeShellBefore(event, hookContext, ctx, broker)
          return
        }
        // Read only event.sessionID (never a Location-level fallback) so a call
        // without an owning session cannot refresh or hold another lease.
        const sessionId = typeof event.sessionID === "string" && event.sessionID ? event.sessionID : undefined
        if (!sessionId) return
        const callId = typeof event.id === "string" && event.id ? event.id : undefined
        const messageId = typeof event.messageID === "string" && event.messageID ? event.messageID : undefined
        if (event.tool === "execute") {
          if (afterRegistered && !disposed && callId && messageId && typeof broker.beginExecuteCall === "function") {
            trackBounded(startedExecuteIds, callId)
            broker.beginExecuteCall({ callId, sessionId, messageId })
          }
          return
        }
        const boxKeys = extractRemoteToolBoxKeys(event.tool, event.input)
        if (boxKeys.length === 0 || typeof broker.beginToolActivity !== "function") return
        const trackedCallId = afterRegistered && !disposed ? callId : undefined
        if (trackedCallId) trackBounded(startedCallIds, trackedCallId)
        const matched = await broker.beginToolActivity({
          ...(trackedCallId ? { callId: trackedCallId } : {}),
          sessionId,
          ...(messageId ? { messageId } : {}),
          boxKeys,
          // Nested calls inside `execute` carry both `codemode: true` and `info`;
          // top-level calls to a Code Mode tool arrive without `info`.
          nested: event.codemode === true && event.info !== undefined,
        })
        if (trackedCallId && (!Array.isArray(matched) || matched.length === 0)) {
          startedCallIds.delete(trackedCallId)
        }
      } catch (error) {
        warn(`couldn't run execute.before hook: ${error}`)
      }
    })
    beforeRegistered = true
    disposeBefore = toHookDisposer(subscription)
  } catch (error) {
    warn(`couldn't hook execute.before: ${error}`)
  }

  if (!beforeRegistered && !afterRegistered) return null

  return async () => {
    if (disposed) return
    disposed = true
    const pending: Promise<unknown>[] = []
    for (const callId of [...startedCallIds]) {
      startedCallIds.delete(callId)
      try {
        const res = broker.endToolActivity?.({ callId, refresh: true })
        if (res) pending.push(Promise.resolve(res))
      } catch {
        /* ignore */
      }
    }
    for (const callId of [...startedExecuteIds]) {
      startedExecuteIds.delete(callId)
      try {
        broker.handleToolEvent?.("failed", { callId })
      } catch {
        /* ignore */
      }
    }
    for (const dispose of [disposeBefore, disposeAfter]) {
      if (!dispose) continue
      try {
        pending.push(Promise.resolve(dispose()))
      } catch {
        /* ignore */
      }
    }
    if (pending.length > 0) await Promise.allSettled(pending)
  }
}

export default {
  id: "opencode-machines-plugin",

  async setup(ctx: any) {
    const options = readOptions(ctx?.options)

    // Loaded lazily so this module (and its tests) works before/without the poller being built.
    const { getSharedBroker } = await import("./server/poller.ts")
    const { broker, releaseRef } = getSharedBroker(options)
    broker.start()

    let rpc: any = null
    if (typeof ctx?.rpc?.register === "function") {
      try {
        rpc = await ctx.rpc.register(BoxesRpc, createRpcHandlers(broker))
      } catch (error) {
        warn(`couldn't register the boxes RPC: ${error}`)
      }
    }

    // at most one "changed" event per debounce window, with a fresh snapshot at flush time
    let changeTimer: ReturnType<typeof setTimeout> | null = null
    const flushChanged = () => {
      changeTimer = null
      const events = rpc?.events
      if (!events || typeof events.emit !== "function") return
      try {
        const snapshot = broker.getSnapshot(0, 0)
        let active = 0
        for (const box of snapshot.boxes) active += box.active_tasks.length
        const emitted: any = events.emit("changed", {
          at_ms: Date.now(),
          boxes: snapshot.boxes.length,
          active_tasks: active,
        })
        if (emitted && typeof emitted.catch === "function") emitted.catch(() => {})
      } catch {
        /* events are advisory; a failed emit must not break the daemon */
      }
    }
    const scheduleChanged = () => {
      if (changeTimer !== null) return
      changeTimer = setTimeout(flushChanged, CHANGE_DEBOUNCE_MS)
      ;(changeTimer as any)?.unref?.()
    }
    let offChange: () => void = () => {}
    try {
      offChange = broker.onChange(scheduleChanged)
    } catch (error) {
      warn(`couldn't subscribe to broker changes: ${error}`)
    }

    // shell.created / shell.exited from the host, in whichever subscription shape it exposes
    let stopShellEvents: (() => void) | null = null
    const handleEvent = (event: unknown) => {
      const ended = parseSessionEndEvent(event)
      if (ended) {
        try {
          broker.handleSessionEvent?.(ended.type, ended.sessionId)
        } catch (error) {
          warn(`couldn't withdraw a session's waits: ${error}`)
        }
        return
      }
      const toolEvent = parseToolEvent(event)
      if (toolEvent) {
        try {
          broker.handleToolEvent?.(toolEvent.type, {
            callId: toolEvent.callId,
            ...(toolEvent.jobId ? { jobId: toolEvent.jobId } : {}),
          })
        } catch (error) {
          warn(`couldn't record a tool event: ${error}`)
        }
        return
      }
      const jobEvent = parseJobEvent(event)
      if (jobEvent) {
        try {
          broker.handleJobEvent?.(jobEvent)
        } catch (error) {
          warn(`couldn't record a job event: ${error}`)
        }
        return
      }
      const parsed = parseShellEvent(event)
      if (!parsed) return
      try {
        broker.handleShellEvent(parsed.type, parsed.info)
      } catch (error) {
        warn(`couldn't record a shell event: ${error}`)
      }
    }
    if (typeof ctx?.event?.subscribe === "function") {
      try {
        const subscription: any = await ctx.event.subscribe((event: unknown) => handleEvent(event))
        if (typeof subscription === "function") {
          stopShellEvents = subscription
        } else if (subscription && typeof subscription.unsubscribe === "function") {
          stopShellEvents = () => subscription.unsubscribe()
        } else if (subscription && typeof subscription[Symbol.asyncIterator] === "function") {
          let closed = false
          stopShellEvents = () => {
            closed = true
          }
          void (async () => {
            try {
              for await (const event of subscription) {
                if (closed) break
                handleEvent(event)
              }
            } catch {
              /* the host closed the stream */
            }
          })()
        }
      } catch (error) {
        warn(`couldn't subscribe to shell events: ${error}`)
      }
    }

    if (typeof ctx?.tool?.transform === "function") {
      try {
        await ctx.tool.transform((tools: any) => registerBoxesTools(tools, broker))
      } catch (error) {
        warn(`couldn't register the boxes tools: ${error}`)
      }
    }

    // Scope remote `tools.shell` calls to the active manual lease and track
    // remote file/transfer tool activity (`edit`, `write`, `patch`,
    // `machine.copy`). Never load-critical.
    let stopToolHook: (() => Promise<void> | void) | null = null
    if (typeof ctx?.tool?.hook === "function") {
      try {
        stopToolHook = await registerToolHooks(ctx, broker)
      } catch (error) {
        warn(`couldn't hook tool execution: ${error}`)
      }
    }

    return async () => {
      try {
        offChange()
      } catch {
        /* ignore */
      }
      if (changeTimer !== null) {
        clearTimeout(changeTimer)
        changeTimer = null
      }
      try {
        stopShellEvents?.()
      } catch {
        /* ignore */
      }
      try {
        await stopToolHook?.()
      } catch {
        /* ignore */
      }
      try {
        releaseRef()
      } catch {
        /* ignore */
      }
    }
  },
}

// ---------------------------------------------------------------------------
// mapping helpers
// ---------------------------------------------------------------------------

function readOptions(raw: any): PluginOptions {
  const options: any = {}
  if (!raw || typeof raw !== "object") return options
  if (typeof raw.dbPath === "string") options.dbPath = raw.dbPath
  if (typeof raw.boxesFile === "string") options.boxesFile = raw.boxesFile
  if (Array.isArray(raw.scanRoots)) {
    options.scanRoots = raw.scanRoots.filter((value: unknown) => typeof value === "string")
  }
  if (typeof raw.serverUrl === "string") options.serverUrl = raw.serverUrl
  if (typeof raw.poll === "boolean") options.poll = raw.poll
  if (typeof raw.reservedFreeBoxes === "number") options.reservedFreeBoxes = raw.reservedFreeBoxes
  if (typeof raw.queueReconnectGraceMs === "number") options.queueReconnectGraceMs = raw.queueReconnectGraceMs
  return options as PluginOptions
}

function toRegisterInput(input: any): RegisterBoxInput {
  const out: any = { key: String(input.key), transport: input.transport }
  const copy = [
    "name",
    "address",
    "role",
    "state",
    "os",
    "arch",
    "cores",
    "max_slots",
    "load_ceiling",
    "notes",
    "gc_enabled",
  ]
  for (const field of copy) {
    if (input?.[field] !== undefined) out[field] = input[field]
  }
  if (Array.isArray(input?.tags)) out.tags = input.tags
  if (Array.isArray(input?.scan_roots)) out.scan_roots = input.scan_roots
  if (input?.ram_mb !== undefined && input.ram_mb !== null) {
    out.ram_bytes = Math.round(Number(input.ram_mb) * 1024 * 1024)
  }
  if (input?.ram_bytes !== undefined && input.ram_bytes !== null && out.ram_bytes === undefined) {
    out.ram_bytes = input.ram_bytes
  }
  return out as RegisterBoxInput
}

function toPickRequest(input: any): PickRequest {
  const out: any = { repos: [] }
  const copy = [
    "title",
    "kind",
    "repos",
    "mode",
    "est_ram_mb",
    "est_cores",
    "size",
    "os",
    "arch",
    "tags",
    "need_paired",
    "box",
    "grace_sec",
    "claim_key",
    "dry_run",
    "caller_session",
    "caller_agent",
    "est_duration_min",
    "long",
    "queue",
    "queue_wait_ms",
    "wait_id",
  ]
  for (const field of copy) {
    if (input?.[field] !== undefined) out[field] = input[field]
  }
  return out as PickRequest
}

function toRunRequest(input: any): RunRequest {
  const out: any = { ...toPickRequest(input), command: String(input?.command ?? "") }
  const copy = ["workdir", "wait_ms"]
  for (const field of copy) {
    if (input?.[field] !== undefined) out[field] = input[field]
  }
  return out as RunRequest
}

function toCleanRequest(input: any): CleanRequest {
  const out: any = {}
  const copy = ["box", "repo", "older_than_hours", "force", "dry_run"]
  for (const field of copy) {
    if (input?.[field] !== undefined) out[field] = input[field]
  }
  return out as CleanRequest
}

// ---------------------------------------------------------------------------
// compact shapes
// ---------------------------------------------------------------------------

function compactBoxRow(box: BoxRow) {
  return {
    id: box.id,
    key: box.key,
    name: box.name,
    is_master: box.is_master === 1,
    transport: box.transport,
    address: box.address,
    role: box.role,
    state: box.state,
    os: box.os,
    arch: box.arch,
    cores: box.cores,
    ram_bytes: box.ram_bytes,
    size: classifyBoxSize(box.cores, box.ram_bytes),
    max_slots: box.max_slots,
    load_ceiling: box.load_ceiling,
    tags: box.tags,
    scan_roots: box.scan_roots,
    notes: box.notes,
    last_seen_ms: box.last_seen_ms,
    last_error: box.last_error,
  }
}

function compactTask(task: TaskRow) {
  return {
    id: task.id,
    box_key: task.box_key,
    title: task.title,
    kind: task.kind,
    status: task.status,
    mode: task.mode,
    shell_id: task.shell_id,
    owner_session: task.owner_session,
    created_at_ms: task.created_at_ms,
    lease_expires_at_ms: task.lease_expires_at_ms,
    heartbeat_at_ms: task.heartbeat_at_ms,
    ended_at_ms: task.ended_at_ms,
    error: task.error,
    hung: Boolean(task.hung_since_ms),
    hung_since_ms: task.hung_since_ms,
    hung_reason: task.hung_reason,
    repos: task.repos.map((repo) => ({
      repo: repo.repo_slug,
      checkout_path: repo.checkout_path,
      target_commit: repo.target_commit,
      target_branch: repo.target_branch,
      mode: repo.mode,
    })),
  }
}

function compactPickResult(result: any) {
  return {
    ok: result.ok,
    box: result.task?.box_key ?? result.selected?.box_key ?? result.box ?? null,
    reason: result.reason,
    unsatisfiable: Boolean(result.unsatisfiable),
    existing_claim: result.existing_claim ?? false,
    selected: result.selected ? compactRanked(result.selected) : null,
    task: result.task ? compactTask(result.task) : null,
    ranked: (result.ranked ?? []).slice(0, 10).map(compactRanked),
    excluded: result.excluded ?? [],
    queued_wait_ms: result.queued_wait_ms ?? null,
    wait_id: result.wait_id ?? null,
    retryable: Boolean(result.retryable),
    retry_until_ms: result.retry_until_ms ?? null,
  }
}

function compactRunResult(result: RunResult) {
  return {
    ok: result.ok,
    box: result.box,
    task_id: result.task_id,
    shell_id: result.shell_id,
    workdir: result.workdir,
    status: result.status,
    exited: result.exited,
    exit_code: result.exit_code,
    output_tail: result.output_tail,
    lease_released: result.lease_released,
    reason: result.reason,
    unsatisfiable: Boolean(result.unsatisfiable),
    selected: result.selected ? compactRanked(result.selected) : null,
    queued_wait_ms: result.queued_wait_ms ?? null,
    wait_id: result.wait_id ?? null,
    retryable: Boolean(result.retryable),
    retry_until_ms: result.retry_until_ms ?? null,
  }
}

function compactRanked(ranked: any) {
  return {
    box_id: ranked.box_id,
    box_key: ranked.box_key,
    box_name: ranked.box_name,
    transport: ranked.transport,
    size: ranked.size,
    admissible: ranked.admissible,
    admission_reasons: ranked.admission_reasons,
    active_excl_tasks: ranked.active_excl_tasks,
    active_ro_tasks: ranked.active_ro_tasks,
    coverage: ranked.coverage,
    repo_matches: (ranked.repo_matches ?? []).map((match: any) => ({
      repo: match.repo,
      score: match.score,
      tier: match.tier,
      checkout_path: match.checkout_path,
      needs_worktree: match.needs_worktree,
      common_git_dir: match.common_git_dir,
    })),
    load_eff_per_core: ranked.load_eff_per_core,
    cpu_pct: ranked.cpu_pct,
    mem_avail_eff_bytes: ranked.mem_avail_eff_bytes,
    disk_free_bytes: ranked.disk_free_bytes,
    summary: ranked.summary,
  }
}

function toStatsWindowMs(hours: unknown): number | undefined {
  if (typeof hours !== "number" || !Number.isFinite(hours)) return undefined
  return Math.max(0, Math.min(TASK_RETENTION_MS, Math.round(hours * 3_600_000)))
}

async function listBoxes(broker: FleetBroker, historyLimit?: number, statsWindowHours?: number) {
  const statsWindowMs = toStatsWindowMs(statsWindowHours)
  // Titles are part of the owner view, so refresh any the cache lacks first.
  const snapshot =
    typeof broker.snapshotWithTitles === "function"
      ? await broker.snapshotWithTitles(historyLimit, statsWindowMs)
      : broker.getSnapshot(historyLimit, statsWindowMs)
  return {
    generated_at_ms: snapshot.generated_at_ms,
    db_path: snapshot.db_path,
    polling: snapshot.polling,
    last_poll_at_ms: snapshot.last_poll_at_ms,
    poll_age_ms: snapshot.poll_age_ms ?? null,
    poll_stalled: snapshot.poll_stalled ?? false,
    poll_stall_reason: snapshot.poll_stall_reason ?? null,
    interval_ms: snapshot.interval_ms,
    reserved_free_boxes: snapshot.reserved_free_boxes ?? 0,
    free_workers: snapshot.free_workers ?? 0,
    free_workers_by_size: snapshot.free_workers_by_size ?? { small: 0, large: 0 },
    wait_queue: snapshot.wait_queue ?? [],
    stats: snapshot.stats ?? null,
    boxes: snapshot.boxes.map((box) => ({
      id: box.id,
      key: box.key,
      name: box.name,
      is_master: box.is_master,
      transport: box.transport,
      role: box.role,
      state: box.state,
      status: box.status,
      connection: box.connection ?? null,
      os: box.os,
      arch: box.arch,
      cores: box.cores,
      ram_bytes: box.ram_bytes,
      size: box.size ?? classifyBoxSize(box.cores, box.latest?.mem_total ?? box.ram_bytes),
      ram_free_bytes: box.latest?.mem_avail ?? null,
      load1: box.load ?? box.latest?.load1 ?? null,
      free_ram_mb: box.free_ram_mb ?? null,
      cpu_pct: box.latest?.cpu_pct ?? null,
      pressure: box.latest?.pressure ?? null,
      active_tasks: box.active_tasks.length,
      hung_tasks: box.active_tasks.filter((task) => task.hung_since_ms != null).length,
      needs_clean: box.needs_clean,
      dirty_reason: box.dirty_reason,
      claims: box.claims ?? [],
      tasks: box.active_tasks.map(compactTask),
      repo_count: box.checkouts.length,
      last_seen_ms: box.last_seen_ms,
      last_repo_scan_ms: box.last_repo_scan_ms,
      last_error: box.last_error,
      tags: box.tags,
    })),
  }
}

function collectRepos(broker: FleetBroker, input: any) {
  const boxKey = typeof input?.box === "string" && input.box ? input.box : undefined
  const repo = typeof input?.repo === "string" && input.repo ? input.repo : undefined

  const checkouts = broker.db.listCheckouts({
    ...(boxKey !== undefined ? { boxKey } : {}),
    ...(repo !== undefined ? { repo } : {}),
  })

  const repos = checkouts.map((checkout) => ({
    box_key: checkout.box_key,
    box_name: checkout.box_name,
    repo: checkout.repo_slug,
    path: checkout.path,
    branch: checkout.branch,
    head_sha: checkout.head_sha,
    dirty: checkout.dirty === 1,
    dirty_count: checkout.dirty_count,
    is_worktree: checkout.is_worktree === 1,
    remote_url: checkout.remote_url,
    owner_session: checkout.owner_session,
    checked_at_ms: checkout.checked_at_ms,
  }))
  const boxes = new Set(checkouts.map((checkout) => checkout.box_key)).size
  return { boxes, repos }
}

// ---------------------------------------------------------------------------
// shell events
// ---------------------------------------------------------------------------

/**
 * The tool or RPC call's abort signal, or undefined. Only read for queued
 * waits: reading a tool context's `signal` opts the call into a cooperative
 * stop, which a queued wait honours by leaving the queue at once.
 */
export function callSignal(context: any): AbortSignal | undefined {
  try {
    const signal = context?.signal ?? context?.abort
    return signal && typeof signal.addEventListener === "function" ? (signal as AbortSignal) : undefined
  } catch {
    return undefined
  }
}

/** `boxes.cancel_wait`: withdraw by id, claim_key or session (default: the caller's session). */
export function cancelWaits(broker: FleetBroker, input: any, callerSession: string | undefined) {
  if (typeof broker.cancelWait !== "function") return { ok: false, withdrawn: [], reason: "broker cannot withdraw waits" }
  const selector: { id?: string; claim_key?: string; session_id?: string } = {}
  if (typeof input?.id === "string" && input.id) selector.id = input.id
  if (typeof input?.claim_key === "string" && input.claim_key) selector.claim_key = input.claim_key
  if (typeof input?.session_id === "string" && input.session_id) selector.session_id = input.session_id
  if (Object.keys(selector).length === 0) {
    if (!callerSession) return { ok: false, withdrawn: [], reason: "pass id, claim_key or session_id" }
    selector.session_id = callerSession
  }
  const withdrawn = broker.cancelWait(selector)
  return {
    ok: withdrawn.length > 0,
    withdrawn,
    reason: withdrawn.length > 0 ? "withdrew " + withdrawn.length + " queued wait(s)" : "no matching queued wait",
  }
}

/**
 * A session that ended for good or was stopped: `session.deleted`,
 * `session.execution.interrupted` and `session.execution.failed` (V2 `data`
 * or V1 `properties` payloads). Its queued waits are withdrawn.
 */
export function parseSessionEndEvent(
  event: any,
): { type: "deleted" | "interrupted" | "failed"; sessionId: string } | null {
  if (!event || typeof event !== "object") return null
  const type = event.type ?? event.name ?? event.event ?? event.kind
  const kind =
    type === "session.deleted"
      ? "deleted"
      : type === "session.execution.interrupted"
        ? "interrupted"
        : type === "session.execution.failed"
          ? "failed"
          : null
  if (!kind) return null
  const payload = event.data ?? event.properties ?? event.payload ?? {}
  // Server shutdown publishes `session.execution.interrupted` with `reason: "shutdown"`
  // while keeping the session's execution claim for restart recovery; keep its
  // detached queue tickets until they are resumed or their reconnect window expires.
  if (kind === "interrupted" && payload.reason === "shutdown") return null
  const sessionId = payload.sessionID ?? payload.session_id ?? payload.info?.id ?? payload.id
  if (typeof sessionId !== "string" || !sessionId) return null
  return { type: kind, sessionId }
}

/**
 * Terminal `session.tool.success` / `session.tool.failed` events (V2 `data` or
 * V1 `properties` payloads). A `success` carrying `metadata.jobID` means the
 * call moved to the background rather than finishing.
 */
export function parseToolEvent(
  event: any,
): { type: "success" | "failed"; callId: string; jobId?: string } | null {
  if (!event || typeof event !== "object") return null
  const type = event.type ?? event.name ?? event.event ?? event.kind
  if (type !== "session.tool.success" && type !== "session.tool.failed") return null
  const payload = event.data ?? event.properties ?? event.payload ?? {}
  const callId = payload.id ?? payload.callID ?? payload.call_id
  if (typeof callId !== "string" || !callId) return null
  const jobId = payload.metadata?.jobID ?? payload.metadata?.job_id
  return {
    type: type === "session.tool.success" ? "success" : "failed",
    callId,
    ...(typeof jobId === "string" && jobId ? { jobId } : {}),
  }
}

/**
 * Background Code Mode job updates (`experimental.job.updated`), used to end
 * in-flight remote tool holds when a backgrounded script ends or is cancelled
 * without firing `execute.after`.
 */
export function parseJobEvent(
  event: any,
): { jobId: string; status: "running" | "completed" | "error" | "cancelled" } | null {
  if (!event || typeof event !== "object") return null
  const type = event.type ?? event.name ?? event.event ?? event.kind
  if (type !== "experimental.job.updated") return null
  const payload = event.data ?? event.properties ?? event.payload ?? {}
  const info = payload.info ?? payload
  if (!info || typeof info !== "object" || info.kind !== "codemode") return null
  const jobId = info.id
  const status = info.status
  if (typeof jobId !== "string" || !jobId) return null
  if (status !== "running" && status !== "completed" && status !== "error" && status !== "cancelled") return null
  return { jobId, status }
}

export function parseShellEvent(
  event: any,
): { type: "created" | "exited" | "deleted"; info: ShellEventInfo } | null {
  if (!event || typeof event !== "object") return null
  const type = event.type ?? event.name ?? event.event ?? event.kind
  if (type !== "shell.created" && type !== "shell.exited" && type !== "shell.deleted") return null

  const payload = event.properties ?? event.data ?? event.payload ?? event
  const detail = payload?.info ?? payload ?? {}
  const metadata = detail.metadata ?? payload?.metadata ?? {}
  const info: {
    id?: string
    cwd?: string
    file?: string
    sessionID?: string
    exitCode?: number | null
    status?: string
  } = {}
  const id = detail.id ?? detail.shell_id ?? detail.shellID ?? detail.shellId
  // The shell's output file carries the machine prefix even when cwd is missing.
  const file = detail.file
  const cwd = detail.cwd ?? detail.directory
  const sessionID =
    metadata.sessionID ?? metadata.session_id ?? detail.sessionID ?? detail.session_id
  if (typeof id === "string") info.id = id
  if (typeof file === "string") info.file = file
  if (typeof cwd === "string") info.cwd = cwd
  if (typeof sessionID === "string") info.sessionID = sessionID
  const exitCode = detail.exitCode ?? detail.exit_code ?? detail.exit ?? detail.code
  if (typeof exitCode === "number") info.exitCode = exitCode
  else if (type !== "shell.created") info.exitCode = null
  if (typeof detail.status === "string") info.status = detail.status
  const kind = type === "shell.created" ? "created" : type === "shell.exited" ? "exited" : "deleted"
  return { type: kind, info }
}

const warn = (message: string) => console.warn(`[opencode-machines] ${message}`)
