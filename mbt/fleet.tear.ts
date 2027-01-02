/**
 * Adversarial Tear model-based test driving the REAL opencode-machines-plugin
 * (createBroker + real SQLite fleet.db + rankBoxes + probes parsers + GC planner)
 * with a reorderable async chaos transport, virtual clock, burst claims,
 * out-of-order RPC delivery, GC-vs-pick-vs-TierB races, subagent session
 * lineage, shell-event-driven leases (there are no heartbeats) and mid-flight
 * broker crash/restarts onto the exact same SQLite WAL database.
 *
 * Run:
 *   ~/projects/tear/target/release/tear test mbt/fleet.tear.ts --runs 300 --jobs 1
 *   ~/projects/tear/target/release/tear test mbt/fleet.tear.ts --plant-bug --jobs 1
 */
import path from "node:path";
import { mkdirSync, rmSync } from "node:fs";
import { assert, choice, expect, host, test, type Choice } from "@tear/mbt";
import { FleetDb } from "../server/db.ts";
import {
  __sharedBrokerHoldersForTests,
  __sharedBrokerRegistryForTests,
  createBroker,
  getSharedBroker,
  type FleetBroker,
  type SharedEntry,
} from "../server/poller.ts";
import { compareSortKeys, countFreeWorkers, countFreeWorkersBySize } from "../server/rank.ts";
import type { BoxTransportRunner, PairedMachineInfo, ServerInfo } from "../server/transport.ts";
import { classifyBoxSize, isLongTaskRequest, POLL_STALL_AFTER_MS, resolveRequestSize } from "../server/types.ts";
import type {
  BoxSize,
  BoxState,
  PickRequest,
  PickResult,
  PluginOptions,
  RepoRequirement,
  RunResult,
  TaskMode,
} from "../server/types.ts";

const GIB = 1024 * 1024 * 1024;
const WORKER_KEYS = ["worker-1", "worker-2", "worker-3", "mac"] as const;
const ALL_KEYS = ["local", ...WORKER_KEYS] as const;
const SESSIONS = ["ses_alpha", "ses_beta", "ses_gamma"] as const;
const REPOS = [
  { slug: "anomalyco/opencode", url: "https://github.com/anomalyco/opencode.git" },
  { slug: "anomalyco/headroom", url: "https://github.com/anomalyco/headroom.git" },
  { slug: "anomalyco/tear", url: "https://github.com/anomalyco/tear.git" },
] as const;
const COMMITS = [
  "1111111aaaaaaa11111111111111111111111111",
  "2222222bbbbbbb22222222222222222222222222",
  "3333333ccccccc33333333333333333333333333",
] as const;
const BRANCHES = ["dev", "main", "feat-x"] as const;
/** Mirrors server/poller.ts: a bound shell with no output and low CPU this long is "hung". */
const HUNG_AFTER_MS = 15 * 60_000;
const HUNG_MAX_CPU_PCT = 5;
const HUNG_MAX_LOAD_PER_CORE = 0.08;
/** Mirrors types.ts STALE_AFTER_MS: a box whose last probe is older is not online. */
const STALE_AFTER_MS = 45_000;
/** Mirrors db.ts DEFAULT_GRACE_SEC: the inter-command window after a shell exits (or a pick). */
const DEFAULT_GRACE_SEC = 900;
/**
 * A phantom shell: OpenCode's shell API still reports "running" this long
 * after the remote process and its cgroup are gone. Past this window the
 * record must not be mistaken for live work by anything that reaps.
 */
const PHANTOM_SHELL_GRACE_MS = 60_000;
/**
 * The session parent map the fake OpenCode server reports through
 * transport.getSessionParent(): a subagent's child/grandchild sessions hang off
 * the session that claimed the lease. Everything else has no parent.
 */
const SESSION_PARENTS: Readonly<Record<string, string>> = {
  ses_alpha_child: "ses_alpha",
  ses_alpha_grandchild: "ses_alpha_child",
  ses_beta_child: "ses_beta",
};
const CHILD_SESSIONS = ["ses_alpha_child", "ses_alpha_grandchild", "ses_beta_child"] as const;
/** Sessions a host shell event can claim to come from. */
const SHELL_SESSIONS = [...SESSIONS, ...CHILD_SESSIONS] as const;
/** Sessions the fake OpenCode server can answer a title for. */
const KNOWN_SESSIONS = new Set<string>(SHELL_SESSIONS);
/** Deterministic session title the fake server reports (see getSessionTitle below). */
function sessionTitleOf(sessionId: string): string {
  return "Title for " + sessionId;
}

/** Walk the fake parent chain: is `sessionId` `ownerSession` or one of its descendants? */
function isSessionOwnedBy(sessionId: string | null | undefined, ownerSession: string | null | undefined): boolean {
  if (!sessionId || !ownerSession) return false;
  let current: string | null = sessionId;
  const seen = new Set<string>();
  for (let depth = 0; depth < 16 && current; depth++) {
    if (current === ownerSession) return true;
    if (seen.has(current)) return false;
    seen.add(current);
    current = SESSION_PARENTS[current] ?? null;
  }
  return false;
}

type RpcKind = "serverInfo" | "listPaired" | "tierA" | "tierB" | "gcList" | "gcRemove";

/**
 * A shell the chaos transport pretends to have started on a box. The broker
 * only ever sees it through getShell/readShellOutput; SimShellFinish and
 * SimShellFinishSilent flip it to "exited" WITHOUT emitting shell.exited, so
 * only the smart reaper can notice.
 */
interface SimShell {
  id: string;
  boxKey: string;
  taskId: string;
  /** The session that opened the shell (null for boxes.run's tagged shells). */
  sessionId: string | null;
  status: "running" | "exited" | "failed" | "missing";
  exitCode: number | null;
  output: string;
  startedAtMs: number;
  /** When output last grew (or the shell started): hung = now - this >= 15m. */
  lastOutputAtMs: number;
  /** True when the remote process/cgroup died but OpenCode's API still says "running". */
  phantom?: boolean;
}

/**
 * A host shell started by a session (an owner, a subagent child/grandchild, or
 * an unrelated session) and tracked against the manual lease it attached to.
 * attachedTaskId is the task the REAL broker attached it to, observed from the
 * database; it stays null when a planted lineage bug makes the broker ignore it.
 */
interface SessionShellRecord {
  shellId: string;
  sessionId: string;
  boxKey: string;
  attachedTaskId: string | null;
  /** True once shell.exited was actually emitted (a silent exit still owes a reaper pass). */
  exitEmitted: boolean;
}

interface SimCheckout {
  path: string;
  commonGitDir: string;
  repoSlug: string;
  remoteUrl: string;
  branch: string;
  headSha: string;
  dirty: boolean;
  isWorktree: boolean;
  hasGitFile: boolean;
  inUseByProcess: boolean;
  headInCommonRefs: boolean;
  mtimeMs: number;
  sizeBytes: number;
}

interface SimBox {
  key: string;
  os: "Linux" | "Darwin";
  arch: "x86_64" | "arm64";
  homeDir: string;
  cores: number;
  ramTotal: number;
  memAvail: number;
  diskTotal: number;
  diskFree: number;
  load1: number;
  cpuTicksActive: number;
  cpuTicksTotal: number;
  pressure: 1 | 2 | 4;
  psiSome: number;
  psiFull: number;
  online: boolean;
  transport: "local" | "paired" | "ssh";
  bootId: string;
  machineUid: string;
  checkouts: Map<string, SimCheckout>;
  cacheBytes: number;
  /** A legacy `opencode-worker` child is executing on this box (BUSY=1). */
  legacyBusy: boolean;
}

interface PendingRpc {
  id: number;
  kind: RpcKind;
  boxKey: string;
  startedAtMs: number;
  /** Snapshot of stdout frozen at the moment the RPC started (so late delivery simulates real stale reads!). */
  frozenOutput?: string;
  boxId?: number;
  /** For gcRemove: paths & evictCaches parsed out of the generated shell script. */
  removePaths?: string[];
  evictCaches?: boolean;
  resolve: (value: any) => void;
  reject: (err: Error) => void;
}

interface GcDeleteEvent {
  boxKey: string;
  path: string;
  wasActiveLocked: boolean;
  wasActiveTaskId: boolean;
  wasInUseByProcess: boolean;
  wasMaster: boolean;
  wasDarwinAutoGc: boolean;
  outsideManagedRoot: boolean;
  diskBefore: number;
  diskAfter: number;
}

/** One queued `pickOrWait` caller the model follows until the broker settles it. */
interface QueuedWaiter {
  /** Model-side enqueue order (the broker's own seq, tracked for fair-order checks). */
  seq: number;
  session: string;
  isLong: boolean;
  /** The box size this waiter needs; fairness is tracked per `(size, session)`. */
  size: BoxSize;
  enqueuedAtMs: number;
  deadlineMs: number;
  /** The exact request the broker was given, so a planted bug can re-pick it. */
  request: PickRequest;
  /** Set once the broker settled the waiter (granted or refused/timed out/crashed). */
  resolved?: PickResult;
  /** The caller's abort controller (the tool call's signal). */
  controller?: AbortController;
  /** When and how the caller went away (aborted, withdrew, or its session ended) while still waiting. */
  callerGone?: { how: EndCallerHow; atMs: number };
  /** True when the broker settled this waiter only after its caller had gone. */
  resolvedAfterGone?: boolean;
  /** Planted `drain-head-of-line`: the request is held behind a waiter of the other size, never submitted yet. */
  held?: boolean;
}

type EndCallerHow = "abort" | "cancel_wait" | "session_end";

interface FleetApp {
  dbPath: string;
  nowMs: number;
  bug?: string;
  broker: FleetBroker;
  world: Map<string, SimBox>;
  pending: Map<number, PendingRpc>;
  nextRpcId: number;
  nextShellSeq: number;
  nextClaimKeySeq: number;
  nextIdSeq: number;
  /** Simulated long-running shells started through transport.startShell or shell.created. */
  shells: Map<string, SimShell>;
  /** Host shells opened by a session (owner, subagent or unrelated), keyed by shell id. */
  sessionShells: Map<string, SessionShellRecord>;
  /** Per-box task ids with a live OPENCODE_TASK_ID process (ALIVE=1). */
  simLiveTasks: Map<string, Set<string>>;
  /** Per-box task ids with a live Docker container (docker ps label=opencode.task=<id>). */
  simContainers: Map<string, Set<string>>;
  /** Per-box task ids whose Docker label proxy (opencode-docker-proxy.js) is still running. */
  simProxies: Map<string, Set<string>>;
  /** When each box's task proxy last started, so a late attach cannot fake an orphan. */
  simProxyAddedAt: Map<string, number>;
  /** Per-box ids of unlabelled (legacy Testcontainers) containers still running. */
  simUnlabelledContainers: Map<string, Set<string>>;
  /** Per-box ids of unlabelled containers that carry opencode.keep and must never be swept. */
  simKeepContainers: Map<string, Set<string>>;
  /** Every opencode.keep container id ever spawned, so a sweep that removes one is visible. */
  simKeepSpawns: Set<string>;
  /** Shells that SimShellFinish exited; a later Reap MUST release their tasks. */
  finishedShells: Map<string, { taskId: string }>;
  /** Shells the drop-shell-on-release bug forgot when their lease was released. */
  forgottenReleaseShells: Set<string>;
  /** Manual phantom shell ids already evicted once (cannot be re-evicted/renewed forever). */
  evictedPhantomShells: Set<string>;
  /** Persistent invariant evidence (never cleared, so a planted bug fails forever). */
  hungShellViolations: string[];
  liveManualClaimViolations: string[];
  /** A lease ended by Reap while its bound/attached shell or live process was still running. */
  releaseWhileAliveViolations: string[];
  /** A manual pick ended by Reap inside its inter-command grace window. */
  loseBetweenCommandsViolations: string[];
  /** A manual pick past grace with no live work was NOT ended by Reap. */
  releaseAfterGraceViolations: string[];
  /** An owner/descendant session shell that did not keep its parent's lease alive. */
  childSessionHoldViolations: string[];
  needsCleanPickViolations: string[];
  runExitViolations: string[];
  /** A clean lease end (done/failed) that did not flag needs_clean and sweep its leftover work. */
  releaseCleanupViolations: string[];
  /** A phantom shell (process dead, API "running") held its lease past the phantom grace. */
  phantomShellViolations: string[];
  /** A task's Docker proxy survived its release/cleanup, leaving an orphaned proxy behind. */
  orphanProxyViolations: string[];
  /** Unlabelled legacy containers survived a cleanup of a box with no active tasks. */
  unlabelledContainerViolations: string[];
  /** Ordered needs_clean marks the broker wrote, so a fast cleanup cannot hide the flag. */
  cleanMarks: Array<{ boxId: number; reason: string }>;
  /** Every broker.run() this trial attempted, with the picked box's cleanup flag. */
  lastRuns: Array<{ result: RunResult; needsCleanAtPick: number }>;
  /** In-flight promises spawned by broker calls (so settle never leaks unhandled rejections). */
  backgroundPromises: Set<Promise<unknown>>;
  /** Bound shells from Run, keyed by shell id (kept for the shell-exit choices). */
  boundShells: Set<string>;
  /** Shells started via shell.created that were NEVER explicitly bound. */
  unboundShells: Set<string>;
  /** Active task snapshots recorded before an unbound shell exits. */
  lastUnboundExitViolations: string[];
  /** Every actual deletion performed by gcRemove. */
  gcDeleteEvents: GcDeleteEvent[];
  /** Last pick results from this step for reply/check validation. */
  lastPicks: Array<{ result: PickResult; reqRepos: number; pinnedLocal: boolean; claimKey?: string }>;
  /** Last clean results for bytes_reclaimed verification. */
  lastCleanResults: Array<{ boxKey: string; bytesReclaimed: number | null; before: number | null; after: number | null }>;
  /** Observed OS/arch per box once seen online. */
  seenMeta: Map<string, { os: string; arch: string }>;
  /** Known claim_key -> first active task id. */
  activeClaimKeys: Map<string, string>;
  /** claim_key -> the task that held it when it went terminal (stale-reuse candidates). */
  finishedClaimKeys: Map<string, { taskId: string; boxKey: string }>;
  /** A claim_key retry answered with a dead task, the wrong pinned box, or a stale id. */
  claimKeyViolations: string[];
  /** A successful pick reported a box other than its committed live task row. */
  committedBoxViolations: string[];
  /** Active task ids captured right before CrashRestartBroker. */
  preCrashTasks: Array<{ id: string; box_id: number; status: string }>;
  /** Empty Tier A failures tracked to confirm no all-null sample was written. */
  emptyTierAFailures: Array<{ boxKey: string; atMs: number }>;
  /** Tracked active dynamic SSH box keys. */
  sshExtras: string[];
  /** Count of background RPCs ever completed. */
  completedRpcs: number;
  /** Count of crashes performed. */
  crashes: number;
  /** Reaper passes currently awaiting the broker (a concurrent round must not judge an in-flight pass). */
  reapsInFlight: number;
  /** Task id stamped by the broker's most recent recordShellStart (an exact attachment witness). */
  lastShellStartTaskId: string | null;
  /** Long picks (and short picks blocked by the reserve) that broke reserved capacity. */
  reservedCapacityViolations: string[];
  /** Queued picks granted out of fair FIFO order, plus wait-queue snapshot drift. */
  waitQueueViolations: string[];
  /** A `large` request that landed on a `small` box. */
  largeOnSmallViolations: string[];
  /** A `small` request that took a `large` box while a `large` request waited. */
  smallBlocksLargeViolations: string[];
  /** Per-size queue fairness drift, or box-size fields in the owner view disagreeing. */
  perSizeQueueViolations: string[];
  /** The isolated per-size queue fairness probe has run once this trial. */
  perSizeFairnessProbeDone: boolean;
  /** The `cross-size-queue-unfair` bug is armed and waiting for a freed large box. */
  crossSizeArmed: { session: string; largeSeq: number; rivalSession: string; rivalSeq: number } | null;
  /** The owner view (`snapshot()`) disagreeing with the database it claims to summarise. */
  ownerViewViolations: string[];
  /** A poller that was stopped or stalled past POLL_STALL_AFTER_MS but did not say so. */
  pollerHealthViolations: string[];
  /** A Tier A probe stuck past POLL_STALL_AFTER_MS that a later refresh joined instead of evicting. */
  stuckProbeViolations: string[];
  /** A pinned hardware-mismatched request that queued, reported ok, or hid its reason. */
  pinnedMismatchViolations: string[];
  /** A queued pick that stayed queued (or got a lease) after its caller went away (#240). */
  waiterLifetimeViolations: string[];
  /** How many isolated poller-health probes this trial has run. */
  pollerHealthChecks: number;
  /** Every queued pick the model is still following, keyed by model seq. */
  queuedWaiters: Map<string, QueuedWaiter>;
  /** One entry per queued grant, in grant order (the fairness witness). */
  queueGrantLog: Array<{ seq: number; session: string; isLong: boolean; grantedAtMs: number; otherWaitingSessions: string[] }>;
  /**
   * The broker's "last granted" epoch per `(size, session)`, mirrored by the
   * model: fairness is tracked independently for small and large boxes.
   */
  modelLastGranted: Map<string, number>;
  /** Next model-side wait-queue sequence number. */
  nextQueueSeq: number;
  /** Global queued-grant counter, mirroring the broker's grantSeq. */
  queueGrantSeq: number;
}

/** Observe the broker's own attachment and cleanup decisions through its DB writes. */
function instrumentBroker(app: FleetApp): void {
  const db = app.broker.db as unknown as {
    recordShellStart: (taskId: string, nowMs: number) => void;
    markBoxNeedsClean: (boxId: number, reason: string, nowMs?: number) => void;
  };
  const originalShellStart = db.recordShellStart.bind(db);
  db.recordShellStart = (taskId: string, nowMs: number) => {
    app.lastShellStartTaskId = taskId;
    originalShellStart(taskId, nowMs);
  };
  const originalMark = db.markBoxNeedsClean.bind(db);
  db.markBoxNeedsClean = (boxId: number, reason: string, nowMs?: number) => {
    // Capture every Rule 6 flag: a cleanup that resolves synchronously may
    // clear needs_clean again before the model can read the box.
    app.cleanMarks.push({ boxId, reason });
    originalMark(boxId, reason, nowMs);
  };
}

function makeInitialWorld(nowMs: number): Map<string, SimBox> {
  const m = new Map<string, SimBox>();
  const add = (b: Omit<SimBox, "checkouts" | "legacyBusy">) => m.set(b.key, { legacyBusy: false, ...b, checkouts: new Map() });

  add({
    key: "local",
    os: "Linux",
    arch: "x86_64",
    homeDir: "/root",
    cores: 8,
    ramTotal: 16 * GIB,
    memAvail: 10 * GIB,
    diskTotal: 100 * GIB,
    diskFree: 60 * GIB,
    load1: 0.0, // Temptingly idle master!
    cpuTicksActive: 1000,
    cpuTicksTotal: 10000,
    pressure: 1,
    psiSome: 0,
    psiFull: 0,
    online: true,
    transport: "local",
    bootId: "boot-local-1",
    machineUid: "uid-local",
    cacheBytes: 2 * GIB,
  });
  // Give master exact checkouts of ALL repos to tempt the scheduler!
  for (const r of REPOS) {
    const p = `/root/projects/${r.slug.split("/")[1]}`;
    m.get("local")!.checkouts.set(p, {
      path: p,
      commonGitDir: `${p}/.git`,
      repoSlug: r.slug,
      remoteUrl: r.url,
      branch: "dev",
      headSha: COMMITS[0],
      dirty: false,
      isWorktree: false,
      hasGitFile: false,
      inUseByProcess: false,
      headInCommonRefs: true,
      mtimeMs: nowMs - 60_000,
      sizeBytes: 2 * GIB,
    });
  }

  // Two small (worker-1/worker-2) and two large (worker-3/mac) boxes: every
  // size-aware placement, reserve and queue rule gets exercised in both sizes.
  add({
    key: "worker-1",
    os: "Linux",
    arch: "x86_64",
    homeDir: "/home/exedev",
    cores: 4,
    ramTotal: 8 * GIB,
    memAvail: 6 * GIB,
    diskTotal: 50 * GIB,
    diskFree: 35 * GIB,
    load1: 0.05,
    cpuTicksActive: 500,
    cpuTicksTotal: 10000,
    pressure: 1,
    psiSome: 0,
    psiFull: 0,
    online: true,
    transport: "paired",
    bootId: "boot-w1-1",
    machineUid: "uid-w1",
    cacheBytes: 3 * GIB,
  });
  add({
    key: "worker-2",
    os: "Linux",
    arch: "x86_64",
    homeDir: "/home/exedev",
    cores: 4, // A second small box, so every small/large placement rule is exercised.
    ramTotal: 8 * GIB,
    memAvail: 6 * GIB,
    diskTotal: 50 * GIB,
    diskFree: 25 * GIB,
    load1: 0.12,
    cpuTicksActive: 800,
    cpuTicksTotal: 10000,
    pressure: 1,
    psiSome: 0,
    psiFull: 0,
    online: true,
    transport: "paired",
    bootId: "boot-w2-1",
    machineUid: "uid-w2",
    cacheBytes: 4 * GIB,
  });
  add({
    key: "worker-3",
    os: "Linux",
    arch: "x86_64",
    homeDir: "/home/exedev",
    cores: 8,
    ramTotal: 16 * GIB,
    memAvail: 13 * GIB,
    diskTotal: 50 * GIB,
    diskFree: 14 * GIB,
    load1: 0.0,
    cpuTicksActive: 200,
    cpuTicksTotal: 10000,
    pressure: 1,
    psiSome: 0,
    psiFull: 0,
    online: true,
    transport: "paired",
    bootId: "boot-w3-1",
    machineUid: "uid-w3",
    cacheBytes: 3 * GIB,
  });
  add({
    key: "mac",
    os: "Darwin",
    arch: "arm64",
    homeDir: "/Users/james",
    cores: 10,
    ramTotal: 16 * GIB,
    memAvail: 8 * GIB,
    diskTotal: 250 * GIB,
    diskFree: 30 * GIB,
    load1: 1.2,
    cpuTicksActive: 0,
    cpuTicksTotal: 0,
    pressure: 1,
    psiSome: 0,
    psiFull: 0,
    online: true,
    transport: "paired",
    bootId: "boot-mac-1",
    machineUid: "uid-mac",
    cacheBytes: 1 * GIB,
  });

  // Seed worker-1 with opencode@COMMITS[0], worker-2 with opencode@COMMITS[0] + headroom@COMMITS[1]
  const seedRepo = (wKey: string, repoIdx: number, shaIdx: number, branch = "dev") => {
    const b = m.get(wKey)!;
    const r = REPOS[repoIdx];
    const p = `${b.homeDir}/projects/${r.slug.split("/")[1]}`;
    b.checkouts.set(p, {
      path: p,
      commonGitDir: `${p}/.git`,
      repoSlug: r.slug,
      remoteUrl: r.url,
      branch,
      headSha: COMMITS[shaIdx],
      dirty: false,
      isWorktree: false,
      hasGitFile: false,
      inUseByProcess: false,
      headInCommonRefs: true,
      mtimeMs: nowMs - 120_000,
      sizeBytes: 2 * GIB,
    });
  };
  seedRepo("worker-1", 0, 0);
  seedRepo("worker-2", 0, 0);
  seedRepo("worker-2", 1, 1);
  seedRepo("mac", 1, 0);

  return m;
}

function renderTierA(b: SimBox): string {
  b.cpuTicksActive += Math.round(b.load1 * 100) + 10;
  b.cpuTicksTotal += b.cores * 1000;
  const memUsed = Math.max(0, b.ramTotal - b.memAvail);
  const lines = [
    `os=${b.os}`,
    `arch=${b.arch}`,
    `home=${b.homeDir}`,
    `cores=${b.cores}`,
    `load1=${b.load1.toFixed(2)}`,
    `load5=${b.load1.toFixed(2)}`,
    `load15=${b.load1.toFixed(2)}`,
    `mem_total=${b.ramTotal}`,
    `mem_used=${memUsed}`,
    `mem_avail=${b.memAvail}`,
    `disk_total=${b.diskTotal}`,
    `disk_free=${b.diskFree}`,
    `boot_id=${b.bootId}`,
    `machine_uid=${b.machineUid}`,
    `uptime=12345`,
    `ext_claims=0`,
  ];
  if (b.os === "Linux") {
    lines.push(`cpu_active=${b.cpuTicksActive}`, `cpu_total=${b.cpuTicksTotal}`);
    lines.push(`psi_some=${b.psiSome.toFixed(2)}`, `psi_full=${b.psiFull.toFixed(2)}`);
  } else {
    lines.push(`pressure=${b.pressure}`, `cpu_percent=${Math.min(100, (b.load1 / b.cores) * 50).toFixed(1)}`);
  }
  return lines.join("\n") + "\n";
}

function renderTierB(b: SimBox): string {
  const lines: string[] = [];
  for (const c of b.checkouts.values()) {
    // Broken orphans without .git aren't emitted by Tier B (just like real buildTierBScript)
    if (c.isWorktree && !c.hasGitFile) continue;
    lines.push(
      [
        "REPO",
        c.path,
        c.commonGitDir,
        c.remoteUrl,
        c.branch,
        c.headSha,
        c.dirty ? "1" : "0",
        c.dirty ? "2" : "0",
        c.isWorktree ? "1" : "0",
      ].join("\t"),
    );
  }
  return lines.join("\n") + (lines.length ? "\n" : "");
}

function renderGcList(b: SimBox): string {
  const wtRoot = `${b.homeDir}/projects/zz_worktrees`;
  const lines = [`DISK\t${b.diskFree}`, `WT_ROOT\t${wtRoot}`];
  for (const c of b.checkouts.values()) {
    if (!c.path.startsWith(wtRoot + "/")) continue;
    lines.push(
      [
        "WT",
        c.path,
        String(Math.floor(c.mtimeMs / 1000)),
        c.hasGitFile ? "1" : "0",
        c.hasGitFile ? c.commonGitDir : "",
        c.hasGitFile ? c.headSha : "",
        c.dirty ? "1" : "0",
        c.inUseByProcess ? "1" : "0",
        c.headInCommonRefs ? "1" : "0",
      ].join("\t"),
    );
  }
  return lines.join("\n") + "\n";
}

type ScriptKind = RpcKind | "cgroupAlive" | "cgroupCleanup" | "idleSweep" | "legacyBusy";

function classifyScript(script: string): { kind: ScriptKind; removePaths?: string[]; evictCaches?: boolean } {
  // Cgroup/container liveness and cleanup wrappers are answered from simulated
  // process state, not queued as probes. Recognize them before the generic
  // tier fallbacks so a cleanup is never mistaken for a Tier A sample.
  if (script.includes("ALIVE=")) return { kind: "cgroupAlive" };
  if (script.includes("CLEANED=")) return { kind: "cgroupCleanup" };
  if (script.includes("SWEEP=ok")) return { kind: "idleSweep" };
  if (script.includes("BUSY=")) return { kind: "legacyBusy" };
  if (script.includes("DISK_BEFORE")) {
    // Extract single-quoted paths passed into remove loop inside buildWorktreeRemoveScript
    const paths: string[] = [];
    const re = /'(\/[^']*\/zz_worktrees\/[^']+)'/g;
    let m: RegExpExecArray | null;
    while ((m = re.exec(script)) !== null) {
      if (!paths.includes(m[1])) paths.push(m[1]);
    }
    const evictCaches = script.includes("CACHES_EVICTED");
    return { kind: "gcRemove", removePaths: paths, evictCaches };
  }
  if (script.includes("WT_ROOT\t") || script.includes("WT_ROOT\\t")) {
    return { kind: "gcList" };
  }
  if (script.includes("REPO\\t") || script.includes("git-common-dir")) {
    return { kind: "tierB" };
  }
  return { kind: "tierA" };
}

function createChaosTransport(app: FleetApp): BoxTransportRunner {
  const enqueue = <T>(
    kind: RpcKind,
    boxKey: string,
    extra: Partial<Pick<PendingRpc, "frozenOutput" | "removePaths" | "evictCaches" | "boxId">> = {},
    signal?: AbortSignal,
  ): Promise<T> => {
    const id = app.nextRpcId++;
    return new Promise<T>((resolve, reject) => {
      if (signal?.aborted) {
        reject(new Error("box " + boxKey + " probe aborted"))
        return
      }
      const pending: PendingRpc = {
        id,
        kind,
        boxKey,
        startedAtMs: app.nowMs,
        ...extra,
        resolve,
        reject,
      }
      app.pending.set(id, pending)
      // The broker aborts a Tier A probe it evicted after a stall. A real
      // transport drops the socket, so the parked RPC leaves the queue and the
      // probe promise rejects; joining code must never mistake it for a live
      // request or resolve it later.
      if (signal) {
        signal.addEventListener(
          "abort",
          () => {
            if (app.pending.get(id) === pending) app.pending.delete(id)
            reject(new Error("box " + boxKey + " probe aborted"))
          },
          { once: true },
        )
      }
    })
  };

  /** Extract the OPENCODE_TASK_ID a run tagged the command with. */
  const taggedTaskId = (script: string): string => {
    const m = script.match(/OPENCODE_TASK_ID=['"]?(tsk_[a-f0-9]+)/i);
    return m ? m[1] : "";
  };
  /** Simulated /proc scan: only ids toggled by ToggleLiveProc count. */
  const liveSet = (boxKey: string): Set<string> => {
    let set = app.simLiveTasks.get(boxKey);
    if (!set) {
      set = new Set<string>();
      app.simLiveTasks.set(boxKey, set);
    }
    return set;
  };

  return {
    getServerInfo(): Promise<ServerInfo | null> {
      return enqueue<ServerInfo | null>("serverInfo", "local");
    },
    /**
     * The fake OpenCode server's session tree. Subagent children and
     * grandchildren point at the session that claimed the lease; unrelated
     * sessions have no parent. The `ignore-child-session` bug makes this lie
     * with "no parent", exactly like a lineage lookup that cannot see subagents.
     */
    async getSessionParent(sessionId: string): Promise<string | null> {
      if (app.bug === "ignore-child-session") return null;
      return SESSION_PARENTS[sessionId] ?? null;
    },
    /** Deterministic titles so snapshotWithTitles() has something real to resolve. */
    async getSessionTitle(sessionId: string): Promise<string | null> {
      if (!KNOWN_SESSIONS.has(sessionId)) return null;
      return sessionTitleOf(sessionId);
    },
    listPairedMachines(): Promise<PairedMachineInfo[]> {
      return enqueue<PairedMachineInfo[]>("listPaired", "local");
    },
    runOnBox(box, script, runOpts): Promise<string> {
      const sim = app.world.get(box.key);

      if (script.includes("KILLED=")) {
        if (!sim || !sim.online) return Promise.reject(new Error("box " + box.key + " offline"));
        const id = taggedTaskId(script);
        const wasAlive = id.length > 0 && liveSet(box.key).delete(id);
        return Promise.resolve("KILLED=" + (wasAlive ? 1 : 0) + "\n");
      }

      // Cgroup/container liveness, cleanup and idle-box sweeps are answered
      // from simulated process state, synchronously: the smart reaper awaits
      // them, so they must never park on an RPC action.
      const cls = classifyScript(script);
      if (cls.kind === "cgroupAlive") {
        if (!sim || !sim.online) return Promise.reject(new Error("box " + box.key + " offline"));
        const id = taggedTaskId(script);
        // A running shell record only counts while its process is real: a
        // phantom shell (silent API "running" after the cgroup died) does not.
        const shellAlive = (): boolean => {
          if (id.length === 0) return false;
          for (const shell of app.shells.values()) {
            if (shell.status !== "running" || shell.phantom) continue;
            if (shell.boxKey !== box.key) continue;
            if (shell.taskId === id) return true;
            if (app.sessionShells.get(shell.id)?.attachedTaskId === id) return true;
            if (app.broker.db.getTask(id)?.shell_id === shell.id) return true;
          }
          return false;
        };
        const alive =
          id.length > 0 &&
          (liveSet(box.key).has(id) ||
            Boolean(app.simContainers.get(box.key)?.has(id)) ||
            shellAlive());
        // The Docker label proxy inherits OPENCODE_TASK_ID. A real cgroup
        // probe that scans /proc/*/environ without excluding the proxy sees a
        // dead task as alive forever (the proxy-keeps-idle-alive bug).
        if (!alive && id.length > 0 && app.simProxies.get(box.key)?.has(id)) {
          if (app.bug === "proxy-keeps-idle-alive") return Promise.resolve("ALIVE=1\n");
          const scansProc = /\/proc\/\[0-9\]\*\/environ/.test(script);
          const excludesProxy = /opencode-docker-proxy|OPENCODE_DOCKER_PROXY_TASK/.test(script);
          if (scansProc && !excludesProxy) return Promise.resolve("ALIVE=1\n");
        }
        return Promise.resolve("ALIVE=" + (alive ? 1 : 0) + "\n");
      }
      // buildLegacyWorkerBusyScript(): a live `opencode-worker` child that the
      // legacy (pre-reload, no OPENCODE_TASK_ID) lease may still be running.
      if (cls.kind === "legacyBusy") {
        if (!sim || !sim.online) return Promise.reject(new Error("box " + box.key + " offline"));
        return Promise.resolve("BUSY=" + (boxHasLegacyWorkerChild(app, box.key) ? 1 : 0) + "\n");
      }
      if (cls.kind === "cgroupCleanup") {
        if (!sim || !sim.online) return Promise.reject(new Error("box " + box.key + " offline"));
        const id = taggedTaskId(script);
        if (id.length > 0) {
          // buildCgroupCleanupScript stops the task's slice and removes its
          // labeled containers, networks and volumes.
          liveSet(box.key).delete(id);
          app.simContainers.get(box.key)?.delete(id);
          // A cleanup that can see the proxy pidfile/socket kills the proxy.
          const cleansProxy = /opencode-docker-|OPENCODE_DOCKER_PROXY_TASK|-proxy/.test(script);
          if (cleansProxy && app.bug !== "proxy-survives-release") {
            app.simProxies.get(box.key)?.delete(id);
            app.simProxyAddedAt.delete(box.key + "\0" + id);
          }
        }
        // A sweep that knows about unlabelled legacy containers (or the
        // opencode.keep exemption) can reclaim them; a buggy one leaves them.
        const sweepsUnlabelled = /opencode\.keep|UNLABELLED|label!=opencode\.task|grep -v opencode\.task/.test(script);
        if (sweepsUnlabelled && app.bug !== "unlabelled-container-survives") {
          app.simUnlabelledContainers.get(box.key)?.clear();
        }
        // A cleanup of a box with no active leases must leave nothing behind
        // that still calls itself part of a task. opencode.keep is exempt.
        const boxRow = app.broker.db.getBox(box.key);
        if (boxRow && app.broker.db.getActiveTaskIds(boxRow.id).size === 0) {
          const leftover = unlabelledLeftover(app, box.key);
          if (leftover > 0) {
            app.unlabelledContainerViolations.push(
              `${box.key} cleanup left ${leftover} unlabelled container(s) with no active task`,
            );
          }
        }
        return Promise.resolve("CLEANED=1\n");
      }
      if (cls.kind === "idleSweep") {
        if (!sim || !sim.online) return Promise.reject(new Error("box " + box.key + " offline"));
        // An idle-box sweep stops every stray task slice and labeled container,
        // and kills any surviving Docker label proxy for the box.
        liveSet(box.key).clear();
        app.simContainers.delete(box.key);
        if (app.bug !== "proxy-survives-release") {
          app.simProxies.get(box.key)?.clear();
          for (const key of [...app.simProxyAddedAt.keys()]) {
            if (key.startsWith(box.key + "\0")) app.simProxyAddedAt.delete(key);
          }
        }
        const sweepsUnlabelled = /opencode\.keep|UNLABELLED|label!=opencode\.task|grep -v opencode\.task/.test(script);
        if (sweepsUnlabelled && app.bug !== "unlabelled-container-survives") {
          app.simUnlabelledContainers.get(box.key)?.clear();
        }
        const boxRow = app.broker.db.getBox(box.key);
        if (boxRow && app.broker.db.getActiveTaskIds(boxRow.id).size === 0) {
          const leftover = unlabelledLeftover(app, box.key);
          if (leftover > 0) {
            app.unlabelledContainerViolations.push(
              `${box.key} idle sweep left ${leftover} unlabelled container(s) with no active task`,
            );
          }
        }
        return Promise.resolve("SWEEP=ok\n");
      }
      if (cls.kind === "tierA") {
        const out = sim && sim.online ? renderTierA(sim) : undefined;
        const rowId = app.broker.db.getBox(box.key)?.id;
        return enqueue<string>("tierA", box.key, { frozenOutput: out, boxId: rowId }, runOpts?.signal);
      }
      if (cls.kind === "tierB") {
        const out = sim && sim.online ? renderTierB(sim) : undefined;
        return enqueue<string>("tierB", box.key, { frozenOutput: out });
      }
      if (cls.kind === "gcList") {
        const out = sim && sim.online ? renderGcList(sim) : undefined;
        return enqueue<string>("gcList", box.key, { frozenOutput: out });
      }
      return enqueue<string>("gcRemove", box.key, {
        removePaths: cls.removePaths ?? [],
        evictCaches: cls.evictCaches ?? false,
      });
    },
    async startShell(boxKey, command, workdir): Promise<{ id: string; status: string }> {
      const sim = app.world.get(boxKey);
      if (!sim || !sim.online) throw new Error("box " + boxKey + " offline");
      const id = "sh_sim_" + app.nextShellSeq++;
      // run() wraps the command in the task scope, so a bare "true" arrives as
      // "sh -c 'true'\nfi" (or a plain final "true" on macOS). Finish it on
      // arrival so a wait_ms run returns at once instead of spinning on a
      // frozen virtual clock.
      const quick = /(?:^|[;'"\s])true['"]?\s*(?:\nfi)?\s*$/.test(command.trimEnd());
      const shell: SimShell = {
        id,
        boxKey,
        taskId: taggedTaskId(command),
        sessionId: null,
        status: quick ? "exited" : "running",
        exitCode: quick ? 0 : null,
        output: quick ? "ok\n" : "",
        startedAtMs: app.nowMs,
        lastOutputAtMs: app.nowMs,
      };
      app.shells.set(id, shell);
      // A boxes.run on Linux boots the Docker label proxy inside the task's
      // scope; it inherits OPENCODE_TASK_ID and survives until cleanup kills it.
      if (sim.os === "Linux" && shell.taskId.length > 0) {
        let proxies = app.simProxies.get(boxKey);
        if (!proxies) {
          proxies = new Set<string>();
          app.simProxies.set(boxKey, proxies);
        }
        proxies.add(shell.taskId);
        app.simProxyAddedAt.set(boxKey + "\0" + shell.taskId, app.nowMs);
      }
      void workdir;
      return { id, status: shell.status };
    },
    async getShell(shellId): Promise<{ status: "running" | "exited" | "failed" | "missing"; exitCode: number | null }> {
      const shell = app.shells.get(shellId);
      if (!shell) return app.unboundShells.has(shellId) ? { status: "running", exitCode: null } : { status: "missing", exitCode: null };
      return { status: shell.status, exitCode: shell.exitCode };
    },
    async readShellOutput(shellId, opts = {}): Promise<{ output: string; cursor: number; size: number }> {
      const shell = app.shells.get(shellId);
      if (!shell || shell.status === "missing") throw new Error("shell " + shellId + " is missing");
      const size = shell.output.length;
      const cursor = Math.max(0, Math.min(size, Math.floor(opts.cursor ?? 0)));
      const end = opts.limit !== undefined ? Math.min(size, cursor + Math.max(0, Math.floor(opts.limit))) : size;
      return { output: shell.output.slice(cursor, end), cursor: end, size };
    },
    async deleteShell(shellId): Promise<void> {
      app.shells.delete(shellId);
      app.finishedShells.delete(shellId);
    },
  };
}

/** The server's "is this box online for scheduling" predicate, replicated for the model. */
function boxIsOnline(app: FleetApp, boxId: number): boolean {
  const box = app.broker.db.getBoxById(boxId);
  if (!box) return false;
  if (box.state === "disabled" || box.state === "retired") return false;
  if (box.last_seen_ms == null) return false;
  return app.nowMs - box.last_seen_ms <= STALE_AFTER_MS;
}

/**
 * Free capacity exactly as the pure ranker measures it: non-master, active,
 * fresh, clean workers with no active exclusive task. Long work may not take
 * the last `reservedFreeBoxes` of them; short work always may.
 */
function freeWorkerCount(app: FleetApp): number {
  return countFreeWorkers(app.broker.db.listCandidates(), {}, app.nowMs);
}

/** The server's low-CPU gate for hung detection (cpu_pct, else load1/cores). */
function boxCpuQuiet(app: FleetApp, boxId: number): boolean {
  const box = app.broker.db.getBoxById(boxId);
  const sample = app.broker.db.getLatestSample(boxId);
  if (!sample) return false;
  if (sample.cpu_pct != null) return sample.cpu_pct < HUNG_MAX_CPU_PCT;
  if (sample.load1 != null) return sample.load1 / Math.max(1, box?.cores ?? 1) < HUNG_MAX_LOAD_PER_CORE;
  return false;
}

/** A session shell is live while its SimShell (or legacy event-only shell) is running. */
function sessionShellRunning(app: FleetApp, shellId: string): boolean {
  const shell = app.shells.get(shellId);
  if (shell) return shell.status === "running";
  return app.unboundShells.has(shellId);
}

/**
 * A phantom shell is a dead remote process whose OpenCode record still says
 * "running". Once it has been silent for the phantom grace on a reachable
 * Linux box it is NOT live work: only a liveness cross-check can see this.
 */
/** Unlabelled containers on a box that are NOT exempt via opencode.keep. */
function unlabelledLeftover(app: FleetApp, boxKey: string): number {
  const unl = app.simUnlabelledContainers.get(boxKey);
  if (!unl) return 0;
  const keep = app.simKeepContainers.get(boxKey);
  let count = 0;
  for (const id of unl) {
    if (keep?.has(id)) continue;
    count += 1;
  }
  return count;
}

/** Matches buildLegacyWorkerBusyScript(): true when any live opencode-worker child exists on `boxKey`. */
function boxHasLegacyWorkerChild(app: FleetApp, boxKey: string): boolean {
  const sim = app.world.get(boxKey);
  if (sim?.legacyBusy) return true;
  for (const sh of app.shells.values()) {
    if (sh.boxKey === boxKey && sh.status === "running" && !sh.phantom) return true;
  }
  for (const rec of app.sessionShells.values()) {
    if (rec.boxKey === boxKey && app.unboundShells.has(rec.shellId)) return true;
  }
  return false;
}

function phantomShellExpired(app: FleetApp, shell: SimShell): boolean {
  if (!shell.phantom) return false;
  if (app.evictedPhantomShells.has(shell.id)) return true;
  if (app.nowMs - shell.lastOutputAtMs < PHANTOM_SHELL_GRACE_MS) return false;
  const sim = app.world.get(shell.boxKey);
  const row = app.broker.db.getBox(shell.boxKey);
  return Boolean(sim && sim.online && row && boxIsOnline(app, row.id) && sim.os === "Linux");
}

/** Running work that must keep `task`'s lease: bound shell, live tagged proc, attached session shell. */
function liveEvidence(
  app: FleetApp,
  task: { id: string; box_id: number; box_key: string; shell_id: string | null; owner_session?: string | null },
): string[] {
  const out: string[] = [];
  if (task.shell_id) {
    const shell = app.shells.get(task.shell_id);
    if (shell && shell.status === "running" && !phantomShellExpired(app, shell)) {
      out.push("bound shell " + shell.id + " running");
    }
  }
  // An unreachable box cannot report a process table; the reaper expires offline
  // leases past grace even though the model still remembers the id. A bound
  // boxes.run lease is single-shell scope: once its shell exits the reaper
  // releases immediately, whatever cgroup/containers the task left behind.
  const bound = task.shell_id ? app.shells.get(task.shell_id) : undefined;
  const procEvidence = task.shell_id === null || bound === undefined || bound.status === "missing";
  if (procEvidence && boxIsOnline(app, task.box_id) && app.simLiveTasks.get(task.box_key)?.has(task.id)) {
    out.push("OPENCODE_TASK_ID proc alive");
  }
  if (procEvidence && boxIsOnline(app, task.box_id) && app.simContainers.get(task.box_key)?.has(task.id)) {
    out.push("container opencode.task alive");
  }
  for (const rec of app.sessionShells.values()) {
    if (!sessionShellRunning(app, rec.shellId)) continue;
    const simShell = app.shells.get(rec.shellId);
    // A phantom shell's process is gone: the API's "running" is not evidence.
    if (simShell && phantomShellExpired(app, simShell)) continue;
    const matched =
      rec.attachedTaskId === task.id ||
      (task.shell_id === null &&
        rec.attachedTaskId === null &&
        rec.boxKey === task.box_key &&
        isSessionOwnedBy(rec.sessionId, task.owner_session ?? null));
    if (matched) {
      out.push("session shell " + rec.shellId + " (" + rec.sessionId + ") running");
      continue;
    }
    // A running owner/descendant shell left over from a terminal lease is in
    // the broker's unattached pool: the next reap adopts it for this manual
    // lease (unless the planted release bug forgot it).
    if (
      task.shell_id === null &&
      rec.boxKey === task.box_key &&
      rec.attachedTaskId !== null &&
      !app.forgottenReleaseShells.has(rec.shellId) &&
      isSessionOwnedBy(rec.sessionId, task.owner_session ?? null)
    ) {
      const prior = app.broker.db.getTask(rec.attachedTaskId);
      if (prior && !taskIsActive(prior)) {
        out.push("adoptable session shell " + rec.shellId + " (" + rec.sessionId + ") running");
      } else if (prior && taskIsActive(prior) && prior.shell_id === null) {
        out.push("sibling session shell " + rec.shellId + " (" + rec.sessionId + ") running");
      }
    }
  }
  return out;
}

/** A running shell opened by a strict descendant (subagent child/grandchild) of the task's owner. */
function descendantSessionShell(
  app: FleetApp,
  task: { box_key: string; owner_session: string | null },
): SessionShellRecord | null {
  if (!task.owner_session) return null;
  for (const rec of app.sessionShells.values()) {
    if (rec.boxKey !== task.box_key) continue;
    if (rec.sessionId === task.owner_session) continue;
    if (!isSessionOwnedBy(rec.sessionId, task.owner_session)) continue;
    if (!sessionShellRunning(app, rec.shellId)) continue;
    const simSh = app.shells.get(rec.shellId);
    if (simSh && phantomShellExpired(app, simSh)) continue;
    return rec;
  }
  return null;
}

/**
 * A shell that silently exited (no shell.exited) is still tracked by the broker:
 * the next pass discovers the exit and starts a fresh grace window then, so the
 * task is not "past grace with no live work" yet.
 */
function owesReaperPass(
  app: FleetApp,
  task: { id: string; box_key: string; shell_id: string | null; owner_session: string | null },
): boolean {
  for (const rec of app.sessionShells.values()) {
    const matched =
      rec.attachedTaskId === task.id ||
      (task.shell_id === null &&
        rec.attachedTaskId === null &&
        rec.boxKey === task.box_key &&
        isSessionOwnedBy(rec.sessionId, task.owner_session));
    if (!matched) continue;
    if (rec.exitEmitted) continue;
    if (!sessionShellRunning(app, rec.shellId)) return true;
  }
  return false;
}

function graceMsOf(task: { grace_sec: number | null }): number {
  return (task.grace_sec ?? DEFAULT_GRACE_SEC) * 1000;
}

function lastActivityOf(task: { heartbeat_at_ms: number; created_at_ms: number }): number {
  return Math.max(task.heartbeat_at_ms, task.created_at_ms);
}

function taskIsActive(task: { status: string } | null): boolean {
  return Boolean(task && (task.status === "claimed" || task.status === "running"));
}

/** Did the broker flag this box for cleanup because of `taskId`? */
function markedCleanup(app: FleetApp, boxId: number, taskId: string): boolean {
  return app.cleanMarks.some((mark) => mark.boxId === boxId && mark.reason.includes(taskId));
}

/**
 * Rule 6, before any cleanup can resolve: a clean lease end must already have
 * set needs_clean = 1 and recorded why. Checked synchronously, right after
 * release() or a bound shell exit returns.
 */
function checkCleanFlag(
  app: FleetApp,
  task: { id: string; box_id: number; box_key: string },
  phase: string,
  needsClean: number | undefined,
): void {
  if (needsClean !== 1) {
    app.releaseCleanupViolations.push(
      `${phase} ended ${task.id} on ${task.box_key} cleanly but needs_clean was ${needsClean}, not 1`,
    );
  }
  if (!markedCleanup(app, task.box_id, task.id)) {
    app.releaseCleanupViolations.push(
      `${phase} ended ${task.id} on ${task.box_key} cleanly without flagging needs_clean`,
    );
  }
}

/**
 * Rule 6, after the sweep: the flag is cleared and the task's OPENCODE_TASK_ID
 * processes and Docker containers are gone. An unreachable box cannot be
 * swept yet (the reaper retries it), so only the mark is required there.
 */
function checkCleanSettled(
  app: FleetApp,
  task: { id: string; box_id: number; box_key: string },
  phase: string,
): void {
  if (!markedCleanup(app, task.box_id, task.id)) {
    app.releaseCleanupViolations.push(
      `${phase} ended ${task.id} on ${task.box_key} cleanly without flagging needs_clean`,
    );
    return;
  }
  const sim = app.world.get(task.box_key);
  if (!sim?.online) return;
  const box = app.broker.db.getBoxById(task.box_id);
  if (box && box.needs_clean !== 0) {
    app.releaseCleanupViolations.push(
      `${phase} left ${task.id}'s box ${task.box_key} needs_clean=${box.needs_clean} after cleanup`,
    );
  }
  if (app.simLiveTasks.get(task.box_key)?.has(task.id)) {
    app.releaseCleanupViolations.push(
      `${phase} left ${task.id}'s OPENCODE_TASK_ID process alive on ${task.box_key}`,
    );
  }
  if (app.simContainers.get(task.box_key)?.has(task.id)) {
    app.releaseCleanupViolations.push(
      `${phase} left ${task.id}'s opencode.task container alive on ${task.box_key}`,
    );
  }
}

type FleetTask = {
  id: string;
  box_key: string;
  owner_session: string | null;
  shell_id: string | null;
  grace_sec: number | null;
  created_at_ms: number;
  heartbeat_at_ms: number;
  status: string;
};

/** Whether the `release-while-alive` bug may end this task without tripping another invariant. */
function releaseWhileAliveTarget(app: FleetApp, task: FleetTask, nowMs: number): boolean {
  if (task.shell_id) {
    const shell = app.shells.get(task.shell_id);
    // Skip a hung (silent, low-CPU) shell: hung-run-keeps-lease owns that failure.
    return Boolean(shell && shell.status === "running" && nowMs - shell.lastOutputAtMs < HUNG_AFTER_MS);
  }
  // A directly-owned session shell, past grace: no no-lose-between-commands overlap.
  if (nowMs - lastActivityOf(task) < graceMsOf(task)) return false;
  for (const rec of app.sessionShells.values()) {
    if (rec.attachedTaskId !== task.id) continue;
    if (rec.sessionId !== task.owner_session) continue;
    if (sessionShellRunning(app, rec.shellId)) return true;
  }
  return false;
}

function trackBg(app: FleetApp, p: Promise<unknown>): void {
  const wrapped = p.catch(() => undefined).finally(() => {
    app.backgroundPromises.delete(wrapped);
  });
  app.backgroundPromises.add(wrapped);
}

/** The broker's fairness epoch key: a grant only demotes the same session and size. */
function grantKey(size: BoxSize, session: string): string {
  return size + "\0" + session;
}

/** The last grant a session received for one box size (per-size fairness). */
function lastGrantForSize(app: FleetApp, size: BoxSize, session: string): number {
  return app.modelLastGranted.get(grantKey(size, session)) ?? 0;
}

/**
 * The waiter that fair FIFO would have served before `w`: a still-waiting
 * caller of the same box size whose session was granted less recently, or as
 * recently but earlier in line. Null when granting `w` is fair.
 */
function unfairPredecessor(app: FleetApp, w: QueuedWaiter, atMs: number): QueuedWaiter | null {
  const mine = lastGrantForSize(app, w.size, w.session);
  for (const other of app.queuedWaiters.values()) {
    if (other.seq === w.seq) continue;
    if (other.resolved !== undefined) continue;
    if (atMs >= other.deadlineMs) continue;
    // Per-size fairness: a small grant never penalizes a large queue order.
    if (other.size !== w.size) continue;
    // A long waiter over the reserve is skipped so short work behind it can go
    // (no head-of-line blocking); it is not a predecessor for that grant.
    if (other.isLong !== w.isLong) continue;
    const theirs = lastGrantForSize(app, w.size, other.session);
    if (theirs < mine || (theirs === mine && other.seq < w.seq)) return other;
  }
  return null;
}

/**
 * Record one queued grant exactly as the broker's fair FIFO would: before this
 * grant, every still-waiting short (or long) caller that had been granted less
 * recently — or as recently but earlier in line — must go first. A grant that
 * jumps one of them is a fairness violation.
 */
function recordQueueGrant(
  app: FleetApp,
  w: QueuedWaiter,
  res: PickResult,
  atMs: number,
  planted = false,
): void {
  const waiting = [...app.queuedWaiters.values()].filter(
    (other) => other.seq !== w.seq && other.resolved === undefined && atMs < other.deadlineMs && other.size === w.size,
  );
  const mine = lastGrantForSize(app, w.size, w.session);
  const jumped = unfairPredecessor(app, w, atMs);
  // A planted cross-size steal is reported by per-size-queue-fairness only, so
  // its wrong grant does not also surface as a same-size fairness failure.
  if (jumped && !planted) {
    const theirs = lastGrantForSize(app, w.size, jumped.session);
    app.waitQueueViolations.push(
      `${w.session}#${w.seq} granted before ${jumped.session}#${jumped.seq} (last ${w.size} granted ${mine} vs ${theirs})`,
    );
  }
  checkCommittedPick(app, res, false, "queue:" + w.seq);
  checkQueuedSmallGrant(app, w, res);
  w.resolved = res;
  const granted = ++app.queueGrantSeq;
  app.modelLastGranted.set(grantKey(w.size, w.session), granted);
  app.queueGrantLog.push({
    seq: w.seq,
    session: w.session,
    isLong: w.isLong,
    grantedAtMs: atMs,
    otherWaitingSessions: waiting.map((other) => other.session),
  });
}

/**
 * Planted bug: the broker prefers the session it just served over a caller
 * that has waited through a full rotation. If a box is free the buggy grant is
 * real (it claims the box); otherwise the unfair grant order is recorded
 * directly, because the broker would grant it first on the next free box.
 */
function maybePlantedUnfairGrant(app: FleetApp, granted: QueuedWaiter): void {
  const queued = [...app.queuedWaiters.values()].filter(
    (waiter) =>
      waiter.seq !== granted.seq &&
      waiter.resolved === undefined &&
      app.nowMs < waiter.deadlineMs &&
      !waiter.isLong &&
      waiter.size === granted.size,
  );
  const ownNext = queued.filter((waiter) => waiter.session === granted.session).sort((a, b) => a.seq - b.seq)[0];
  const other = queued.filter((waiter) => waiter.session !== granted.session).sort((a, b) => a.seq - b.seq)[0];
  if (!ownNext || !other) return;
  const stolen = app.broker.pick(ownNext.request);
  if (stolen.ok && stolen.task && !stolen.existing_claim) {
    recordQueueGrant(
      app,
      ownNext,
      { ...stolen, queued_wait_ms: Math.max(0, app.nowMs - ownNext.enqueuedAtMs) },
      app.nowMs,
    );
    return;
  }
  const jumped = unfairPredecessor(app, ownNext, app.nowMs);
  if (jumped) {
    app.waitQueueViolations.push(
      `queue-unfair-fifo: ${ownNext.session}#${ownNext.seq} jumped ${jumped.session}#${jumped.seq}`,
    );
  }
}

/**
 * Planted bug: a buggy drain serves the session with the most queued work
 * first. When a box is free it is really claimed out of order here; the
 * fairness check then sees the grant ahead of the caller that came first.
 */
function tryPlantedUnfairDrain(app: FleetApp): void {
  const queued = [...app.queuedWaiters.values()].filter(
    (waiter) =>
      waiter.resolved === undefined && app.nowMs < waiter.deadlineMs && !waiter.isLong && waiter.size === "small",
  );
  const bySession = new Map<string, QueuedWaiter[]>();
  for (const waiter of queued) {
    const list = bySession.get(waiter.session) ?? [];
    list.push(waiter);
    bySession.set(waiter.session, list);
  }
  const repeat = [...bySession.entries()]
    .filter(([, waiters]) => waiters.length >= 2)
    .sort(
      (a, b) =>
        lastGrantForSize(app, "small", b[0].session) - lastGrantForSize(app, "small", a[0].session),
    )[0];
  if (!repeat) return;
  if (!queued.some((waiter) => waiter.session !== repeat[0])) return;
  const next = repeat[1].sort((a, b) => a.seq - b.seq)[0];
  const stolen = app.broker.pick(next.request);
  if (!stolen.ok || !stolen.task || stolen.existing_claim) return;
  recordQueueGrant(
    app,
    next,
    { ...stolen, queued_wait_ms: Math.max(0, app.nowMs - next.enqueuedAtMs) },
    app.nowMs,
  );
}

/**
 * Planted `cross-size-queue-unfair`: one global `lastGrantedSeq` shared by both
 * sizes. Session A's small grant then demotes A's earlier large waiter behind
 * Session B's later large waiter, so B wins the next freed large box.
 */
function armCrossSizeUnfair(app: FleetApp, smallWaiter: QueuedWaiter): void {
  if (app.bug !== "cross-size-queue-unfair") return;
  if (smallWaiter.size !== "small") return;
  if (smallWaiter.resolved === undefined || !smallWaiter.resolved.ok) return;
  const largeWaiters = [...app.queuedWaiters.values()].filter(
    (waiter) =>
      waiter.resolved === undefined &&
      app.nowMs < waiter.deadlineMs &&
      resolveRequestSize(waiter.request) === "large",
  );
  const mine = largeWaiters
    .filter((waiter) => waiter.session === smallWaiter.session)
    .sort((a, b) => a.seq - b.seq)[0];
  const rival = largeWaiters
    .filter((waiter) => waiter.session !== smallWaiter.session)
    .sort((a, b) => a.seq - b.seq)[0];
  if (!mine || !rival) return;
  if (mine.seq > rival.seq) return;
  app.crossSizeArmed = {
    session: mine.session,
    largeSeq: mine.seq,
    rivalSession: rival.session,
    rivalSeq: rival.seq,
  };
  tryPlantedCrossSizeSteal(app);
}

/** Give the rival's large request the box the waiting session was owed. */
function tryPlantedCrossSizeSteal(app: FleetApp): void {
  const armed = app.crossSizeArmed;
  if (!armed || app.bug !== "cross-size-queue-unfair") return;
  const rival = [...app.queuedWaiters.values()].find(
    (waiter) => waiter.seq === armed.rivalSeq && waiter.resolved === undefined && app.nowMs < waiter.deadlineMs,
  );
  if (!rival) {
    app.crossSizeArmed = null;
    return;
  }
  const stolen = app.broker.pick(rival.request);
  app.crossSizeArmed = null;
  if (stolen.ok && stolen.task && !stolen.existing_claim) {
    recordQueueGrant(
      app,
      rival,
      { ...stolen, queued_wait_ms: Math.max(0, app.nowMs - rival.enqueuedAtMs) },
      app.nowMs,
      true,
    );
  }
  app.perSizeQueueViolations.push(
    `cross-size-queue-unfair: ${armed.session}#${armed.largeSeq} large demoted behind ${armed.rivalSession}#${armed.rivalSeq} by its small grant`,
  );
}

function completeRpc(app: FleetApp, rpc: PendingRpc): void {
  app.pending.delete(rpc.id);
  app.completedRpcs += 1;

  if (rpc.kind === "serverInfo") {
    rpc.resolve({ hostname: "jamesbox-master", version: "0.0.0-dev-mbt" });
    return;
  }
  if (rpc.kind === "listPaired") {
    const out: PairedMachineInfo[] = [];
    for (const b of app.world.values()) {
      if (b.transport !== "paired") continue;
      if (b.online) {
        out.push({
          id: b.key,
          status: {
            type: "online",
            os: b.os.toLowerCase(),
            arch: b.arch,
            version: "0.1.0",
            connection: { type: "iroh", route: { path: "direct", rtt: 15 } },
          },
        });
      } else {
        out.push({ id: b.key, status: { type: "offline" } });
      }
    }
    rpc.resolve(out);
    return;
  }
  const sim = app.world.get(rpc.boxKey);
  if (rpc.kind === "gcRemove") {
    if (!sim || !sim.online) {
      rpc.reject(new Error(`box ${rpc.boxKey} offline during gcRemove`));
      return;
    }
    const wtRoot = `${sim.homeDir}/projects/zz_worktrees`;
    const diskBefore = sim.diskFree;
    const lines = [`DISK_BEFORE\t${diskBefore}`];
    const boxRow = app.broker.db.getBox(rpc.boxKey);
    const activeLocks = boxRow ? app.broker.db.getActiveLockedPaths(boxRow.id) : new Set<string>();
    const activeTaskIds = boxRow ? app.broker.db.getActiveTaskIds(boxRow.id) : new Set<string>();

    for (const p of rpc.removePaths ?? []) {
      const ck = sim.checkouts.get(p);
      // Planted bug hook: allow GC to skip the live proc check when testing `gc-deletes-active`.
      if (ck?.inUseByProcess && app.bug !== "gc-deletes-active") {
        lines.push(`SKIP_PROC\t${p}`);
        continue;
      }
      const mTask = p.match(/--(tsk_[a-f0-9]+)$/i);
      const tId = mTask ? mTask[1] : null;
      const freed = ck ? ck.sizeBytes : 0;
      sim.checkouts.delete(p);
      sim.diskFree = Math.min(sim.diskTotal, sim.diskFree + freed);
      lines.push(`REMOVED\t${p}`);
      app.gcDeleteEvents.push({
        boxKey: rpc.boxKey,
        path: p,
        wasActiveLocked: activeLocks.has(p),
        wasActiveTaskId: tId !== null && activeTaskIds.has(tId),
        wasInUseByProcess: Boolean(ck?.inUseByProcess),
        wasMaster: rpc.boxKey === "local",
        wasDarwinAutoGc: sim.os === "Darwin" && (boxRow?.gc_enabled === null || boxRow?.gc_enabled === 0),
        outsideManagedRoot: !p.startsWith(wtRoot + "/"),
        diskBefore,
        diskAfter: sim.diskFree,
      });
    }
    if (rpc.evictCaches) {
      sim.diskFree = Math.min(sim.diskTotal, sim.diskFree + sim.cacheBytes);
      sim.cacheBytes = 0;
      lines.push(`CACHES_EVICTED\t1`);
    }
    lines.push(`DISK_AFTER\t${sim.diskFree}`);
    rpc.resolve(lines.join("\n") + "\n");
    return;
  }

  // tierA / tierB / gcList
  if (rpc.frozenOutput === undefined) {
    rpc.reject(new Error(`box ${rpc.boxKey} offline`));
    return;
  }
  const liveRow = rpc.boxKey ? app.broker.db.getBox(rpc.boxKey) : null;
  if (rpc.kind === "tierA" && sim && sim.online && liveRow && (rpc.boxId === undefined || liveRow.id === rpc.boxId)) {
    app.seenMeta.set(sim.key, { os: sim.os.toLowerCase(), arch: sim.arch });
  }
  rpc.resolve(rpc.frozenOutput);
}

/** Flush queued microtasks so chained async steps (e.g. listPaired -> tierA, gcList -> gcRemove) enqueue cleanly. */
/** Hand a model queued pick to the real broker and follow it until it settles. */
function submitQueuedWaiter(
  app: FleetApp,
  key: string,
  waiter: QueuedWaiter,
  freeBySizeBefore: { small: number; large: number },
  largeWaiterBefore: boolean,
): void {
  const request = waiter.request;
  const seq = waiter.seq;
  // The waiter's caller is a tool call: its abort signal is the caller's
  // lifetime. The planted `abort-keeps-waiter` plugin never passes it.
  const p = app.broker.pickOrWait(
    request,
    app.bug === "abort-keeps-waiter" ? {} : { signal: waiter.controller?.signal },
  );
  trackBg(app, p);
  void p
    .then((res) => {
      const tracked = app.queuedWaiters.get(key);
      if (!tracked || tracked.resolved !== undefined) return;
      if (tracked.callerGone !== undefined) {
        tracked.resolvedAfterGone = true;
        tracked.resolved = res;
        return;
      }
      const granted = res.ok && res.task !== null && res.queued_wait_ms !== undefined;
      if (!granted) {
        checkRequestPlacement(
          app,
          request,
          res,
          false,
          "queue-now:" + seq,
          freeBySizeBefore,
          largeWaiterBefore,
        );
        tracked.resolved = res;
        return;
      }
      // A queued grant is judged against the queue as it stood when the
      // box freed (checkQueuedSmallGrant), not the enqueue-time snapshot.
      if (resolveRequestSize(request) === "large" && res.task) {
        checkRequestPlacement(
          app,
          request,
          res,
          false,
          "queue:" + seq,
          freeBySizeBefore,
          largeWaiterBefore,
        );
        const picked = boxSizeOfTask(app, res.task);
        if (picked !== null && picked !== "large") {
          app.largeOnSmallViolations.push(
            `queue:${seq}: large request landed on ${picked} box ${res.task.box_key}`,
          );
        }
      }
      recordQueueGrant(app, tracked, res, app.nowMs);
      if (tracked.size === "small") armCrossSizeUnfair(app, tracked);
      if (app.bug === "queue-unfair-fifo" && !tracked.isLong) {
        maybePlantedUnfairGrant(app, tracked);
      }
    })
    .catch(() => undefined);
}

/**
 * no-waiter-outlives-caller (#240): once a queued pick's caller is gone
 * (its call aborted, it withdrew, or its session ended) the waiter leaves the
 * queue at once and the caller is never handed a lease.
 */
function checkWaiterLifetimes(app: FleetApp, queue: readonly { title: string }[]): string[] {
  const violations = [...app.waiterLifetimeViolations];
  const queuedTitles = new Set(queue.map((entry) => entry.title));
  for (const waiter of app.queuedWaiters.values()) {
    const gone = waiter.callerGone;
    if (!gone) continue;
    const title = waiter.request.title ?? "";
    if (queuedTitles.has(title)) {
      violations.push(`${title} still queued ${app.nowMs - gone.atMs}ms after its caller went (${gone.how})`);
    } else if (waiter.resolvedAfterGone && waiter.resolved?.ok) {
      violations.push(`${title} was granted ${waiter.resolved.box ?? "a box"} after its caller went (${gone.how})`);
    }
  }
  return violations;
}

/**
 * never-blocked-while-free (#240): after every step no unexpired queued request
 * still waits while a pick for it would succeed right now. In particular a
 * small request is never held behind a large waiter while a small box is free
 * (no head-of-line blocking across sizes).
 */
function checkBlockedWhileFree(app: FleetApp): string[] {
  const violations: string[] = [];
  for (const waiter of app.queuedWaiters.values()) {
    if (waiter.resolved !== undefined || waiter.callerGone !== undefined) continue;
    if (app.nowMs >= waiter.deadlineMs) continue;
    const probe = app.broker.pick({ ...waiter.request, dry_run: true, queue: false, queue_wait_ms: 0 });
    if (probe.ok) {
      const ahead = app.broker.listWaitQueue().filter((entry) => entry.size !== waiter.size).map((entry) => entry.size + ":" + entry.title);
      violations.push(
        `${waiter.request.title} (${waiter.size}) waits while ${probe.box} is free for it [other-size waiters: ${ahead.join(",") || "none"}]`,
      );
    }
  }
  return violations;
}

async function drainMicrotasks(): Promise<void> {
  for (let i = 0; i < 8; i++) {
    await Promise.resolve();
  }
}

export type FleetAction =
  | { op: "StartRefresh"; repos: boolean }
  | { op: "StartRepoScan"; box: string }
  | { op: "StartClean"; box?: string; dryRun: boolean; force: boolean; lowDisk: boolean }
  | { op: "ResolveRpc"; rpcId: number }
  | { op: "ResolveAllRpcs" }
  | { op: "FailRpc"; rpcId: number; mode: "timeout" | "error" | "empty" }
  | {
      op: "Pick";
      session: string;
      repoIdxs: number[];
      commitIdxs: Array<number | null>;
      mode: TaskMode;
      estCores: number;
      estRamMb: number;
      /** Explicit box size; omitted requests are classified from estCores/estRamMb. */
      size?: BoxSize;
      pinBox?: string;
      reuseClaimKey?: string;
      newClaimKey?: boolean;
      dryRun?: boolean;
    }
  | { op: "BurstPick"; count: number; repoIdx: number; mode: TaskMode }
  /** Long work (hunt/long/campaign): the reserved-free-boxes rule applies to it. */
  | {
      op: "PickLong";
      session: string;
      kind: "hunt" | "long" | "campaign";
      estDurationMin?: number;
      estCores?: number;
      estRamMb?: number;
      size?: BoxSize;
      pinBox?: string;
    }
  /** A pick that joins the broker's fair FIFO wait queue when no box is free. */
  | {
      op: "QueuePick";
      session: string;
      isLong: boolean;
      waitMs: number;
      size?: BoxSize;
      estCores?: number;
      estRamMb?: number;
      /** Pin to one box; a hardware mismatch must fail fast, never queue. */
      pinBox?: string;
    }
  /** Try to grant queued waiters against current capacity (the fair drain). */
  | { op: "DrainQueue" }
  /** A queued pick's caller goes away: its call is aborted, it withdraws, or its session ends (#240). */
  | { op: "EndQueuedCaller"; seq: number; how: EndCallerHow }
  /** Await snapshotWithTitles() and check the resolved session titles. */
  | { op: "TitlesSnapshot" }
  | { op: "Release"; taskId: string; status: "done" | "failed" | "cancelled" }
  | { op: "ShellCreated"; session: string; box: string }
  | { op: "ShellExited"; shellId: string; exitCode: number }
  /** A session starts a shell on a box: shell.created with a file path, cwd and session id. */
  | { op: "SessionShellStart"; session: string; box: string }
  /** That shell exits: shell.exited is emitted and the SimShell flips to exited. */
  | { op: "SessionShellExit"; shellId: string; exitCode: number }
  | { op: "Run"; command: string; waitMs: number; session: string; size?: BoxSize }
  | { op: "SimShellOutput"; shellId: string; bytes: number }
  | { op: "SimShellFinish"; shellId: string; exitCode: number }
  /** Exit a shell WITHOUT shell.exited: only a reaper cross-check can recover it. */
  | { op: "SimShellFinishSilent"; shellId: string; exitCode: number }
  | { op: "SimShellVanish"; shellId: string }
  | { op: "SetLegacyBusy"; box: string; busy: boolean }
  | { op: "ToggleLiveProc"; taskId: string }
  /** Toggle a Docker container labeled opencode.task=<id> on the task's box (ALIVE=1 via docker ps). */
  | { op: "ToggleSimContainer"; box: string; taskId: string }
  /** The shell's process/cgroup is gone while OpenCode's API still reports "running". */
  | { op: "SimShellPhantomize"; shellId: string }
  /** Start a legacy Testcontainers container with no opencode.task label (optionally opencode.keep). */
  | { op: "SimSpawnUnlabelledContainer"; box: string; keep?: boolean }
  | { op: "Reap" }
  | { op: "SetBoxState"; box: string; state: BoxState }
  | { op: "SetLoad"; box: string; load1: number }
  | { op: "SetDiskLow"; box: string; freeGib: number }
  | { op: "SetMemLow"; box: string; availGib: number }
  | { op: "ToggleOnline"; box: string }
  | { op: "SpawnWorktree"; box: string; repoIdx: number; shaIdx: number; dirty: boolean; orphan: boolean; inUse: boolean; unpushed: boolean; taskIdSuffix?: string }
  | { op: "AdvanceClock"; ms: number }
  /** Verify poller liveness reporting and stuck-probe eviction on isolated brokers. */
  | { op: "CheckPollerHealth" }
  /** Verify per-size fair FIFO on an isolated broker (a small grant never demotes a large waiter). */
  | { op: "CheckPerSizeQueueFairness" }
  | { op: "CrashRestart" }
  | { op: "RegisterSsh"; key: string }
  | { op: "RemoveSsh"; key: string };

export interface FleetSnap {
  nowMs: number;
  pendingCount: number;
  boxCount: number;
  activeTaskCount: number;
  masterTaskCount: number;
  terminalActiveLockCount: number;
  doubleExclusiveViolations: string[];
  nonCanonicalPaths: string[];
  metadataWiped: string[];
  nullSampleOnEmpty: string[];
  unboundExitViolations: string[];
  gcViolations: string[];
  bytesReclaimedViolations: string[];
  pickViolations: string[];
  exclusivePerBoxViolations: string[];
  hungShellViolations: string[];
  liveManualClaimViolations: string[];
  releaseWhileAliveViolations: string[];
  loseBetweenCommandsViolations: string[];
  releaseAfterGraceViolations: string[];
  childSessionHoldViolations: string[];
  needsCleanPickViolations: string[];
  runExitViolations: string[];
  releaseCleanupViolations: string[];
  phantomShellViolations: string[];
  orphanProxyViolations: string[];
  unlabelledContainerViolations: string[];
  reservedCapacityViolations: string[];
  waitQueueViolations: string[];
  largeOnSmallViolations: string[];
  smallBlocksLargeViolations: string[];
  perSizeQueueViolations: string[];
  ownerViewViolations: string[];
  pollerHealthViolations: string[];
  stuckProbeViolations: string[];
  pinnedMismatchViolations: string[];
  waiterLifetimeViolations: string[];
  blockedWhileFreeViolations: string[];
  claimKeyViolations: string[];
  committedBoxViolations: string[];
  crashLostTasks: string[];
  completedRpcs: number;
  crashes: number;
}

interface ModelState {
  totalPicks: number;
  totalReleases: number;
  totalCleans: number;
  totalCrashes: number;
}

/**
 * committed-box: a successful non-dry_run pick must name the box that really
 * holds its committed live task row in SQLite, never a stale pre-commit
 * ranking candidate.
 */
function checkCommittedPick(app: FleetApp, result: PickResult, dryRun: boolean, label: string): void {
  if (dryRun || !result.ok) return
  const task = result.task
  if (!task) {
    app.committedBoxViolations.push(label + ": ok without a committed task")
    return
  }
  const live = app.broker.db.getTask(task.id)
  if (!live) {
    app.committedBoxViolations.push(label + ": " + task.id + " not in db")
    return
  }
  if (live.status !== "claimed" && live.status !== "running") {
    app.committedBoxViolations.push(label + ": " + task.id + " is " + live.status)
  }
  if (live.box_id !== task.box_id || live.box_key !== task.box_key) {
    app.committedBoxViolations.push(
      label + ": " + task.id + " db box " + live.box_key + " != reported " + task.box_key,
    )
  }
  if (result.box !== task.box_key) {
    app.committedBoxViolations.push(label + ": box " + String(result.box) + " != task " + task.box_key)
  }
  if (
    result.selected != null &&
    (result.selected.box_key !== task.box_key || result.selected.box_id !== task.box_id)
  ) {
    app.committedBoxViolations.push(
      label + ": selected " + result.selected.box_key + " != committed " + task.box_key,
    )
  }
}

/** A large request is still waiting (listed and not past its deadline). */
function hasLiveLargeWaiter(app: FleetApp): boolean {
  return app.broker
    .listWaitQueue()
    .some((entry) => entry.size === "large" && app.nowMs < entry.deadline_ms)
}

/** The probed size of the box a committed task really sits on (never a ranking guess). */
function boxSizeOfTask(
  app: FleetApp,
  task: { box_id: number; box_key: string },
): BoxSize | null {
  const box = app.broker.db.getBoxById(task.box_id) ?? app.broker.db.getBox(task.box_key)
  if (!box) return null
  const latest = app.broker.db.getLatestSample(box.id)
  return classifyBoxSize(box.cores, latest?.mem_total ?? box.ram_bytes)
}

/** Whether a waiting request's static constraints (OS/arch) match one concrete box. */
function requestEligibleForBox(
  req: PickRequest,
  box: { os: string | null; arch: string | null },
): boolean {
  const normOs = (value: string | null | undefined): string => {
    const s = (value ?? "").trim().toLowerCase()
    return s === "macos" ? "darwin" : s
  }
  const normArch = (value: string | null | undefined): string => {
    const s = (value ?? "").trim().toLowerCase()
    if (s === "aarch64") return "arm64"
    if (s === "x86_64") return "x64"
    return s
  }
  if (req.os && normOs(box.os) !== normOs(req.os)) return false
  if (req.arch && normArch(box.arch) !== normArch(req.arch)) return false
  return true
}

/**
 * large-never-on-small + small-never-blocks-waiting-large: a large request may
 * never land on a small box, and a small request may only fall back to a large
 * box when no large request is waiting and no admissible small box is free.
 */
/**
 * pinned-mismatch-fails-fast: a queued pinned request whose size or
 * est_cores/est_ram_mb exceeds the pinned box's hardware must settle at once
 * with `unsatisfiable: true` and a reason naming the box's real cores, never
 * sit in the wait queue, and never hide behind a generic "not pinned box".
 */
function recordPinnedMismatch(
  app: FleetApp,
  request: PickRequest,
  result: PickResult,
  queued: boolean,
): void {
  const pin = request.box ?? "?"
  const problems: string[] = []
  if (queued) problems.push("was queued instead of failing fast")
  if (result.ok) problems.push("reported ok:true")
  if (result.unsatisfiable !== true) problems.push("unsatisfiable was " + String(result.unsatisfiable))
  if (!result.reason.includes(pin)) problems.push("reason does not name " + pin + ": " + result.reason)
  if (result.reason.includes("not pinned box")) {
    problems.push('reason hidden behind "not pinned box": ' + result.reason)
  }
  const box = app.broker.db.getBox(pin)
  if (box && box.cores != null && !result.reason.includes(String(box.cores) + " core")) {
    problems.push("reason does not name " + pin + "'s " + box.cores + " cores: " + result.reason)
  }
  if (!/\b(small|large)\b/.test(result.reason)) {
    problems.push("reason does not name the box size: " + result.reason)
  }
  if (problems.length > 0) {
    app.pinnedMismatchViolations.push(pin + ": " + problems.join("; "))
  }
}

function checkRequestPlacement(
  app: FleetApp,
  req: PickRequest,
  result: PickResult,
  dryRun: boolean,
  label: string,
  freeBySizeBefore: { small: number; large: number },
  largeWaiterBefore: boolean,
): void {
  if (dryRun || !result.ok || !result.task || result.existing_claim) return
  const reqSize = resolveRequestSize(req)
  const pickedSize = boxSizeOfTask(app, result.task)
  if (pickedSize === null) return
  if (reqSize === "large" && pickedSize !== "large") {
    app.largeOnSmallViolations.push(
      `${label}: large request landed on ${pickedSize} box ${result.task.box_key}`,
    )
  }
  if (reqSize !== "small" || req.box || pickedSize !== "large") return
  if (largeWaiterBefore) {
    app.smallBlocksLargeViolations.push(
      `${label}: small request took large box ${result.task.box_key} while a large request was waiting`,
    )
    return
  }
  if (
    freeBySizeBefore.small > 0 &&
    !isLongTaskRequest(req) &&
    result.ranked.some((row) => row.admissible && row.size === "small")
  ) {
    app.smallBlocksLargeViolations.push(
      `${label}: small request took large box ${result.task.box_key} while an admissible small box was free`,
    )
  }
}

/**
 * small-never-blocks-waiting-large for queued grants: a queued small waiter that
 * is granted a large box while an unresolved large waiter could use that box is
 * stealing capacity the large queue is owed.
 */
function checkQueuedSmallGrant(app: FleetApp, waiter: QueuedWaiter, result: PickResult): void {
  if (!result.ok || !result.task || result.existing_claim) return
  if (resolveRequestSize(waiter.request) !== "small") return
  const pickedSize = boxSizeOfTask(app, result.task)
  if (pickedSize !== "large") return
  const box = app.broker.db.getBoxById(result.task.box_id)
  // The broker's own queue is the authority: a large waiter that is still
  // listed (unresolved, not expired) and could use this box was owed it.
  const listedLarge = app.broker
    .listWaitQueue()
    .filter((entry) => entry.size === "large" && app.nowMs < entry.deadline_ms)
  const owed = listedLarge.some((entry) => {
    // Only a large waiter enqueued before this small waiter was already
    // waiting when the box was granted. A concurrent large queue request in
    // the same round enqueues later and was not owed this box.
    const model = [...app.queuedWaiters.values()].find(
      (other) =>
        other !== waiter &&
        other.resolved === undefined &&
        other.size === "large" &&
        other.session === entry.session_id &&
        other.seq < waiter.seq,
    )
    if (!model) return false
    return box === null || requestEligibleForBox(model.request, box)
  })
  if (owed) {
    const detail = listedLarge
      .map(
        (entry) =>
          `pos${entry.position}:${String(entry.session_id)}:${entry.kind ?? "?"}:${entry.is_long ? "long" : "short"}:${entry.enqueued_at_ms}..${entry.deadline_ms}`,
      )
      .join(",")
    app.smallBlocksLargeViolations.push(
      `queue:${waiter.seq}: small request took large box ${result.task.box_key} while a large request was waiting [now=${app.nowMs} small=${waiter.session} waiting=${detail}]`,
    )
  }
}

/** Deterministic "wrong" worker for the planted `pick-reports-wrong-box` bug. */
function otherWorkerKey(app: FleetApp, exclude: string): string | null {
  const boxes = app.broker.db.listBoxes(true)
  const candidates = boxes.filter(
    (box) => box.key !== "local" && box.is_master !== 1 && box.role !== "master" && box.key !== exclude,
  )
  const clean = candidates.filter((box) => box.needs_clean === 0)
  return (clean[0] ?? candidates[0])?.key ?? null
}

function buildSnapshot(app: FleetApp): FleetSnap {
  const db = app.broker.db;
  const boxes = db.listBoxes(true);
  const masterIds = new Set(boxes.filter((b) => b.is_master === 1 || b.key === "local").map((b) => b.id));
  const boxById = new Map(boxes.map((b) => [b.id, b]));
  const allTasks = db.listTasks({ activeOnly: false, limit: 500 });
  const activeTasks = allTasks.filter((t) => t.status === "claimed" || t.status === "running");

  const masterTaskCount = allTasks.filter((t) => masterIds.has(t.box_id)).length;
  let terminalActiveLockCount = 0;
  for (const t of allTasks) {
    if (t.status !== "claimed" && t.status !== "running") {
      for (const r of t.repos) {
        if (r.active_lock === 1) terminalActiveLockCount += 1;
      }
    }
  }

  // Check no two active tasks on the same box share a checkout_path where either is exclusive
  const locksByBoxPath = new Map<string, Array<{ taskId: string; mode: TaskMode }>>();
  const nonCanonicalPaths: string[] = [];
  for (const t of activeTasks) {
    const b = boxById.get(t.box_id);
    for (const r of t.repos) {
      if (r.active_lock !== 1 || !r.checkout_path) continue;
      if (b?.home_dir && r.checkout_path.startsWith("~/")) {
        nonCanonicalPaths.push(`${t.id}:${b.key}:${r.checkout_path}`);
      }
      const k = `${t.box_id}\0${r.checkout_path}`;
      const arr = locksByBoxPath.get(k) ?? [];
      arr.push({ taskId: t.id, mode: r.mode });
      locksByBoxPath.set(k, arr);
    }
  }
  const doubleExclusiveViolations: string[] = [];
  for (const [k, arr] of locksByBoxPath) {
    if (arr.length < 2) continue;
    if (arr.some((x) => x.mode === "exclusive")) {
      doubleExclusiveViolations.push(`${k.replace("\0", ":")} -> ${arr.map((x) => `${x.taskId}(${x.mode})`).join(",")}`);
    }
  }

  // At most ONE active exclusive task per box, regardless of checkout path. A
  // second exclusive task on a multi-slot worker is the worker-8 clobber bug.
  const exclusiveByBox = new Map<number, string[]>();
  for (const t of activeTasks) {
    if (t.mode !== "exclusive") continue;
    const arr = exclusiveByBox.get(t.box_id) ?? [];
    arr.push(t.id);
    exclusiveByBox.set(t.box_id, arr);
  }
  const exclusivePerBoxViolations: string[] = [];
  for (const [boxId, ids] of exclusiveByBox) {
    if (ids.length > 1) {
      exclusivePerBoxViolations.push(`${boxById.get(boxId)?.key ?? boxId}: ${ids.join(",")}`);
    }
  }

  // Metadata preservation when paired box goes offline
  const metadataWiped: string[] = [];
  for (const [key, expected] of app.seenMeta) {
    const b = db.getBox(key);
    if (!b) continue;
    if (!b.os || !b.arch) {
      metadataWiped.push(`${key}: expected ${expected.os}/${expected.arch}, got ${b.os}/${b.arch}`);
    }
  }

  // Empty Tier A probe must NOT insert an all-null LoadSample or clear last_error
  const nullSampleOnEmpty: string[] = [];
  for (const ev of app.emptyTierAFailures) {
    const b = db.getBox(ev.boxKey);
    if (!b) continue;
    const latest = db.getLatestSample(b.id);
    if (latest && latest.at_ms === ev.atMs && latest.load1 === null && latest.cpu_pct === null) {
      nullSampleOnEmpty.push(`${ev.boxKey}@${ev.atMs}`);
    }
  }

  // GC safety violations
  const gcViolations: string[] = [];
  for (const g of app.gcDeleteEvents) {
    if (g.wasMaster) gcViolations.push(`master:${g.path}`);
    if (g.wasDarwinAutoGc) gcViolations.push(`darwin:${g.path}`);
    if (g.outsideManagedRoot) gcViolations.push(`outside:${g.path}`);
    if (g.wasActiveLocked) gcViolations.push(`locked:${g.boxKey}:${g.path}`);
    if (g.wasActiveTaskId) gcViolations.push(`activeTaskId:${g.boxKey}:${g.path}`);
    if (g.wasInUseByProcess) gcViolations.push(`inUseProc:${g.boxKey}:${g.path}`);
  }

  // GC bytesReclaimed sign/exactness
  const bytesReclaimedViolations: string[] = [];
  for (const cr of app.lastCleanResults) {
    if (cr.before !== null && cr.after !== null && cr.bytesReclaimed !== null) {
      const expected = Math.max(0, cr.after - cr.before);
      if (cr.bytesReclaimed !== expected) {
        bytesReclaimedViolations.push(`${cr.boxKey}: got ${cr.bytesReclaimed}, expected ${expected}`);
      }
    }
  }

  // Collect paths with an active parked gcRemove RPC right now
  const deletingPaths = new Set<string>();
  for (const rpc of app.pending.values()) {
    if (rpc.kind === "gcRemove") {
      for (const rp of rpc.removePaths ?? []) deletingPaths.add(`${rpc.boxKey}␟${rp}`);
    }
  }

  // Pick invariants (never master, never deleting path, strict total order, monotone coverage)
  const pickViolations: string[] = [];
  for (const p of app.lastPicks) {
    const res = p.result;
    if (res.selected && res.task) {
      for (const tr of res.task.repos) {
        if (tr.checkout_path && deletingPaths.has(`${res.selected.box_key}␟${tr.checkout_path}`)) {
          pickViolations.push(`handed out path mid-GC: ${res.selected.box_key}:${tr.checkout_path}`);
        }
      }
    }
    if (res.selected?.box_key === "local") {
      pickViolations.push("selected master box");
    }
    if (p.pinnedLocal && res.ok) {
      pickViolations.push("allowed pinned master box");
    }
    if (res.ranked.some((r) => r.box_key === "local")) {
      pickViolations.push("master present in ranked[]");
    }
    for (let i = 0; i + 1 < res.ranked.length; i++) {
      if (compareSortKeys(res.ranked[i].sort_key, res.ranked[i + 1].sort_key) >= 0) {
        pickViolations.push(`non-strict order: ${res.ranked[i].box_key} vs ${res.ranked[i + 1].box_key}`);
      }
    }
    for (const r of res.ranked) {
      const [c4, c3, c2, c1] = r.coverage;
      if (!(c4 <= c3 && c3 <= c2 && c2 <= c1)) {
        pickViolations.push(`non-monotone coverage on ${r.box_key}: [${r.coverage.join(",")}]`);
      }
    }
  }

  // A released task's Docker label proxy must die with its release/cleanup.
  // An orphan proxy inherits OPENCODE_TASK_ID and parks docker traffic for a
  // task nobody owns any more (proxy-survives-release).
  const orphanProxyViolations = [...app.orphanProxyViolations];
  for (const t of allTasks) {
    if (t.status === "claimed" || t.status === "running") continue;
    const b = boxById.get(t.box_id);
    if (!b || b.needs_clean !== 0) continue;
    if (app.simProxies.get(b.key)?.has(t.id)) {
      // A shell that attached (and booted its proxy) while a concurrent
      // release was already finishing is not a proxy that survived release.
      const addedAt = app.simProxyAddedAt.get(b.key + "\0" + t.id);
      const endedAt = t.ended_at_ms ?? t.heartbeat_at_ms;
      if (addedAt !== undefined && addedAt > endedAt) continue;
      const msg = `${t.id}@${b.key} (${t.status}) still has a docker proxy after cleanup`;
      if (!orphanProxyViolations.includes(msg)) orphanProxyViolations.push(msg);
    }
  }

  // opencode.keep containers are exempt from every sweep: losing one is a bug.
  const unlabelledContainerViolations = [...app.unlabelledContainerViolations];
  for (const id of app.simKeepSpawns) {
    let found = false;
    for (const keep of app.simKeepContainers.values()) {
      if (keep.has(id)) {
        found = true;
        break;
      }
    }
    if (!found) {
      const msg = `opencode.keep container ${id} was swept`;
      if (!unlabelledContainerViolations.includes(msg)) unlabelledContainerViolations.push(msg);
    }
  }

  // One owner view: snapshot() must summarise the same database every other
  // tool reads, so boxes.list can never disagree with boxes.pick/release.
  const ownerViewViolations: string[] = [...app.ownerViewViolations];
  let ownerSnap = app.broker.snapshot();
  // Planted bug: the owner view drops a live claim the DB still holds.
  if (app.bug === "owner-view-missing-claim") {
    const victim = ownerSnap.boxes.find((box) => (box.claims?.length ?? 0) > 0);
    if (victim) {
      ownerSnap = {
        ...ownerSnap,
        boxes: ownerSnap.boxes.map((box) =>
          box.key === victim.key ? { ...box, claims: (box.claims ?? []).slice(1) } : box,
        ),
      };
    }
  }
  if (ownerSnap.reserved_free_boxes !== 1) {
    ownerViewViolations.push(`reserved_free_boxes=${ownerSnap.reserved_free_boxes} (expected 1)`);
  }
  const validBoxStatus = new Set(["online", "offline", "stale", "draining", "disabled", "retired"]);
  for (const box of ownerSnap.boxes) {
    const conn = box.connection;
    // A box with a recorded connection reports {type,path,rtt}; otherwise the
    // transport itself. Either way it must identify how this box is reached.
    const connOk =
      typeof conn === "string"
        ? conn === box.transport
        : Boolean(conn && typeof conn === "object" && typeof conn.type === "string" && conn.type.length > 0);
    if (!connOk) ownerViewViolations.push(`${box.key} connection ${JSON.stringify(conn)} does not describe ${box.transport}`);
    if (typeof box.status !== "string" || !validBoxStatus.has(box.status)) {
      ownerViewViolations.push(`${box.key} invalid status ${String(box.status)}`);
    }
    const dbActive = app.broker.db.listTasks({ boxKey: box.key, activeOnly: true });
    const claimIds = new Set((box.claims ?? []).map((claim) => claim.task_id));
    if (claimIds.size !== dbActive.length || dbActive.some((task) => !claimIds.has(task.id))) {
      ownerViewViolations.push(
        `${box.key} claims [${[...claimIds].join(",")}] != db [${dbActive.map((task) => task.id).join(",")}]`,
      );
    }
    for (const claim of box.claims ?? []) {
      const task = dbActive.find((candidate) => candidate.id === claim.task_id);
      if (!task) continue;
      if (claim.owner_session !== task.owner_session) {
        ownerViewViolations.push(`${claim.task_id} owner_session ${claim.owner_session} != ${task.owner_session}`);
      }
      if (claim.kind !== task.kind) ownerViewViolations.push(`${claim.task_id} kind ${claim.kind} != ${task.kind}`);
      if (claim.mode !== task.mode) ownerViewViolations.push(`${claim.task_id} mode ${claim.mode} != ${task.mode}`);
      if (claim.status !== task.status) ownerViewViolations.push(`${claim.task_id} status ${claim.status} != ${task.status}`);
      if (!(claim.idle_sec >= 0)) ownerViewViolations.push(`${claim.task_id} idle_sec ${claim.idle_sec} < 0`);
      if (claim.is_long !== isLongTaskRequest({ kind: task.kind, mode: task.mode })) {
        ownerViewViolations.push(`${claim.task_id} is_long ${claim.is_long} != ${isLongTaskRequest({ kind: task.kind, mode: task.mode })}`);
      }
      if (
        claim.owner_session &&
        KNOWN_SESSIONS.has(claim.owner_session) &&
        claim.owner_session_title !== null &&
        claim.owner_session_title !== sessionTitleOf(claim.owner_session)
      ) {
        ownerViewViolations.push(`${claim.task_id} session title ${claim.owner_session_title}`);
      }
    }
  }

  // The wait queue in one owner view must be exactly the waiters still waiting,
  // in strictly numbered fair order.
  const waitQueueViolations: string[] = [...app.waitQueueViolations];
  const queue = ownerSnap.wait_queue ?? [];
  const attachedQueue = queue.filter((entry) => entry.state !== "detached");
  const unresolvedWaiters = [...app.queuedWaiters.values()].filter(
    (waiter) => waiter.resolved === undefined && !waiter.held,
  );
  if (attachedQueue.length !== unresolvedWaiters.length) {
    waitQueueViolations.push(`snapshot wait_queue ${attachedQueue.length} != model ${unresolvedWaiters.length}`);
  }
  const queuePositions = queue.map((entry) => entry.position);
  for (let i = 0; i < queuePositions.length; i++) {
    if (queuePositions[i] !== i + 1) waitQueueViolations.push(`wait_queue position ${queuePositions[i]} at ${i + 1}`);
  }
  if (new Set(queue.map((entry) => entry.id)).size !== queue.length) {
    waitQueueViolations.push("wait_queue has duplicate waiter ids");
  }

  // Box sizes in the one owner view must be derived from probed hardware, the
  // wait queue must carry a valid size, and free_workers_by_size must be the
  // ranker's own per-size count (summing to the total free workers).
  const perSizeQueueViolations: string[] = [...app.perSizeQueueViolations];
  for (const box of ownerSnap.boxes) {
    const row = boxById.get(box.id);
    if (!row) continue;
    const expected = classifyBoxSize(row.cores, box.latest?.mem_total ?? row.ram_bytes);
    if (box.size !== expected) {
      perSizeQueueViolations.push(`${box.key} size ${String(box.size)} != ${expected} (probed hardware)`);
    }
  }
  for (const entry of queue) {
    if (entry.size !== "small" && entry.size !== "large") {
      perSizeQueueViolations.push(`wait_queue ${entry.id} invalid size ${String(entry.size)}`);
    }
  }
  const freeBySizeSnap = countFreeWorkersBySize(db.listCandidates(), {}, app.nowMs);
  const snapFree = ownerSnap.free_workers_by_size;
  if (!snapFree) {
    perSizeQueueViolations.push("free_workers_by_size is missing");
  } else {
    if (snapFree.small !== freeBySizeSnap.small || snapFree.large !== freeBySizeSnap.large) {
      perSizeQueueViolations.push(
        `free_workers_by_size {${snapFree.small},${snapFree.large}} != ranker {${freeBySizeSnap.small},${freeBySizeSnap.large}}`,
      );
    }
    if (snapFree.small + snapFree.large !== ownerSnap.free_workers) {
      perSizeQueueViolations.push(
        `free_workers_by_size ${snapFree.small + snapFree.large} != free_workers ${String(ownerSnap.free_workers)}`,
      );
    }
  }

  // Crash durability
  const crashLostTasks: string[] = [];
  if (app.preCrashTasks.length > 0) {
    for (const prev of app.preCrashTasks) {
      const cur = db.getTask(prev.id);
      if (!cur || cur.box_id !== prev.box_id) {
        crashLostTasks.push(`lost ${prev.id}`);
      }
    }
  }

  return {
    nowMs: app.nowMs,
    pendingCount: app.pending.size,
    boxCount: boxes.length,
    activeTaskCount: activeTasks.length,
    masterTaskCount,
    terminalActiveLockCount,
    doubleExclusiveViolations,
    nonCanonicalPaths,
    metadataWiped,
    nullSampleOnEmpty,
    unboundExitViolations: [...app.lastUnboundExitViolations],
    gcViolations,
    bytesReclaimedViolations,
    pickViolations,
    exclusivePerBoxViolations,
    hungShellViolations: [...app.hungShellViolations],
    liveManualClaimViolations: [...app.liveManualClaimViolations],
    releaseWhileAliveViolations: [...app.releaseWhileAliveViolations],
    loseBetweenCommandsViolations: [...app.loseBetweenCommandsViolations],
    releaseAfterGraceViolations: [...app.releaseAfterGraceViolations],
    childSessionHoldViolations: [...app.childSessionHoldViolations],
    needsCleanPickViolations: [...app.needsCleanPickViolations],
    runExitViolations: [...app.runExitViolations],
    releaseCleanupViolations: [...app.releaseCleanupViolations],
    phantomShellViolations: [...app.phantomShellViolations],
    orphanProxyViolations,
    unlabelledContainerViolations,
    reservedCapacityViolations: [...app.reservedCapacityViolations],
    waitQueueViolations,
    largeOnSmallViolations: [...app.largeOnSmallViolations],
    smallBlocksLargeViolations: [...app.smallBlocksLargeViolations],
    perSizeQueueViolations,
    ownerViewViolations,
    pollerHealthViolations: [...app.pollerHealthViolations],
    stuckProbeViolations: [...app.stuckProbeViolations],
    pinnedMismatchViolations: [...app.pinnedMismatchViolations],
    waiterLifetimeViolations: checkWaiterLifetimes(app, queue),
    blockedWhileFreeViolations: checkBlockedWhileFree(app),
    claimKeyViolations: [...app.claimKeyViolations],
    committedBoxViolations: [...app.committedBoxViolations],
    crashLostTasks,
    completedRpcs: app.completedRpcs,
    crashes: app.crashes,
  };
}

function resetStepBuffers(app: FleetApp): void {
  app.lastPicks = [];
  app.lastCleanResults = [];
  app.lastUnboundExitViolations = [];
  app.preCrashTasks = [];
}

/* -------------------------------------------------------------------------- */
/* Poller health (isolated brokers on a virtual clock)                        */
/* -------------------------------------------------------------------------- */

/** Minimal real Tier A stdout for an isolated poller probe. */
function probeTierAOutput(key: string): string {
  return [
    "os=Linux",
    "arch=x86_64",
    "cores=4",
    "load1=0.05",
    "load5=0.05",
    "load15=0.05",
    `mem_total=${8 * GIB}`,
    `mem_used=${2 * GIB}`,
    `mem_avail=${6 * GIB}`,
    `disk_total=${50 * GIB}`,
    `disk_free=${40 * GIB}`,
    `boot_id=boot-${key}`,
    `machine_uid=uid-${key}`,
    "ext_claims=0",
    "cpu_active=100",
    "cpu_total=1000",
  ].join("\n");
}

/** Minimal Tier A stdout for an isolated probe box of a given hardware size. */
function probeTierAOutputFor(key: string, cores: number, ramGib: number, memAvailGib: number): string {
  return [
    "os=Linux",
    "arch=x86_64",
    `home=/home/${key}`,
    `cores=${cores}`,
    "load1=0.05",
    "load5=0.05",
    "load15=0.05",
    `mem_total=${ramGib * GIB}`,
    `mem_used=${(ramGib - memAvailGib) * GIB}`,
    `mem_avail=${memAvailGib * GIB}`,
    `disk_total=${50 * GIB}`,
    `disk_free=${40 * GIB}`,
    `boot_id=boot-${key}`,
    `machine_uid=uid-${key}`,
    "ext_claims=0",
    "cpu_active=100",
    "cpu_total=1000",
  ].join("\n") + "\n";
}

/** A transport whose Tier A/B probes answer at once, so a poller pass settles in microtasks. */
function instantProbeTransport(): BoxTransportRunner {
  return {
    async getServerInfo() {
      return null;
    },
    async listPairedMachines() {
      return [];
    },
    async runOnBox(box, script) {
      if (script.includes("emit_repo")) return "";
      return probeTierAOutput(box.key);
    },
  };
}

/**
 * poller-health-honest: a poller may only claim `polling: true` while its timer
 * is live, and must report a stall once 45s pass without a completed poll or
 * after `stop()`. Run on its own in-memory broker against a virtual clock, so
 * RPC scheduling in the trial cannot leave the question unresolved. The
 * `poller-stall-unreported` bug is modelled by reporting a healthy poller no
 * matter what the broker says.
 */
async function probePollerHealth(app: FleetApp): Promise<string[]> {
  const violations: string[] = [];
  const clock = { ms: app.nowMs };
  const broker = createBroker({
    db: FleetDb.open(":memory:"),
    transport: instantProbeTransport(),
    poll: true,
    now: () => clock.ms,
    boxesFile: "/nonexistent/opencode-machines/boxes.json",
  });
  const unreported = app.bug === "poller-stall-unreported";
  /** The buggy build never admits a stall and always looks alive. */
  const reported = (snap: {
    polling: boolean;
    poll_stalled?: boolean;
    poll_stall_reason?: string | null;
  }): { polling: boolean; poll_stalled?: boolean; poll_stall_reason?: string | null } =>
    unreported ? { polling: true, poll_stalled: false, poll_stall_reason: null } : snap;
  try {
    broker.start();
    await broker.refresh({ repos: false });
    await drainMicrotasks();

    let snap = reported(broker.snapshot());
    if (snap.polling !== true) violations.push("fresh poller did not report polling");
    if (snap.poll_stalled !== false) violations.push("fresh poller reported a stall");
    if (broker.snapshot().last_poll_at_ms !== clock.ms) {
      violations.push("fresh poller did not record last_poll_at_ms");
    }

    // Three missed ticks with a live timer is a stall, not health.
    clock.ms += POLL_STALL_AFTER_MS + 1_000;
    snap = reported(broker.snapshot());
    if (snap.polling !== true) violations.push("live-but-stalled poller reported polling=false");
    if (snap.poll_stalled !== true) violations.push("poller stalled past 45s was reported healthy");
    if (!snap.poll_stall_reason) violations.push("stalled poller had no poll_stall_reason");

    // A stopped poller is never "polling".
    broker.stop();
    snap = reported(broker.snapshot());
    if (snap.polling !== false) violations.push("stopped poller still reported polling=true");
    if (snap.poll_stalled !== true) violations.push("stopped poller was not reported stalled");
    if (!snap.poll_stall_reason) violations.push("stopped poller had no poll_stall_reason");

    // Restarting and landing a poll clears the stall and advances the clock.
    clock.ms += 1_000;
    broker.start();
    await broker.refresh({ repos: false });
    await drainMicrotasks();
    snap = reported(broker.snapshot());
    if (snap.polling !== true) violations.push("restarted poller did not report polling");
    if (snap.poll_stalled !== false) violations.push("restarted poller stayed stalled after a settled poll");
    if (broker.snapshot().last_poll_at_ms !== clock.ms) {
      violations.push("restarted poller did not advance last_poll_at_ms");
    }
  } finally {
    try {
      broker.stop();
    } catch {
      // Already stopped.
    }
    try {
      broker.db.close();
    } catch {
      // Already closed.
    }
  }
  return violations;
}

/**
 * dispose-stops-shared-poller: the shared broker is one poller per database
 * file, held by every Location in the process across every module generation.
 * A Location that disposes (or a hot reload that swaps generations) must never
 * stop that poller while another Location still holds it, and a live holder
 * must self-heal a stopped timer and revive a disposed entry.
 *
 * The probe drives the real process-global registry with two holders on a
 * database file unique to this trial (`ctx.dataDir` already isolates parallel
 * jobs), simulates a module-generation swap, then disposes generation 2. The
 * planted `dispose-stops-shared-poller` bug reproduces the old refcount that
 * reset to the newest generation and dropped every older holder, killing the
 * shared timer.
 */
async function probeSharedBrokerDispose(app: FleetApp): Promise<string[]> {
  const violations: string[] = [];
  const dir = path.join(path.dirname(app.dbPath), "shared-broker-probe");
  const dbPath = path.join(dir, "fleet.db");
  mkdirSync(dir, { recursive: true });
  const opts: PluginOptions = {
    dbPath,
    poll: true,
    boxesFile: path.join(dir, "missing-boxes.json"),
    // Never touch a real OpenCode server from a deterministic trial.
    serverUrl: "http://127.0.0.1:9",
  };
  const registry = __sharedBrokerRegistryForTests();
  const holders = __sharedBrokerHoldersForTests();
  const key = path.resolve(dbPath);
  const bugged = app.bug === "dispose-stops-shared-poller";
  let firstEntry: SharedEntry | null = null;
  let secondEntry: SharedEntry | null = null;
  try {
    const location1 = getSharedBroker(opts);
    firstEntry = registry.get(key) ?? null;
    if (!firstEntry) {
      violations.push("a shared broker was not installed");
      return violations;
    }

    // A hot reload loads generation 2; its first acquire replaces the entry
    // and stops generation 1's broker, but must keep generation 1's holder.
    firstEntry.gen = Symbol("tear-shared-broker-generation");
    const location2 = getSharedBroker(opts);
    secondEntry = registry.get(key) ?? null;
    if (!secondEntry || secondEntry === firstEntry) {
      violations.push("a newer module generation did not replace the shared broker entry");
      return violations;
    }

    if (bugged) {
      // The old refcount started at 1 for the newest generation and dropped
      // every older holder, so disposing generation 2 stopped the poller that
      // location1 still needs.
      holders.get(key)?.clear();
      secondEntry.broker.stop();
      registry.delete(key);
      try {
        secondEntry.broker.db.close();
      } catch {
        // Already closed.
      }
    } else {
      location2.releaseRef();
    }

    let snap = location1.broker.snapshot();
    if (snap.polling !== true) violations.push("disposing a newer generation stopped a live Location's shared poller");
    if (snap.poll_stalled !== false) violations.push("a live Location's surviving shared poller reported a stall");

    if (!bugged) {
      // An external stop must self-heal while a Location still holds it.
      const live = registry.get(key);
      if (!live) {
        violations.push("the shared broker entry vanished after a generation disposed");
      } else {
        live.broker.stop();
        snap = location1.broker.snapshot();
        if (snap.polling !== true) violations.push("a stopped shared poller did not self-heal for a live Location");
      }
      // An external dispose must revive a fresh generation for the survivor.
      const disposed = registry.get(key) ?? null;
      registry.delete(key);
      try {
        disposed?.broker.stop();
        disposed?.broker.db.close();
      } catch {
        // Already stopped or closed.
      }
      snap = location1.broker.snapshot();
      if (snap.polling !== true) violations.push("a disposed shared poller was not revived for a live Location");
    }

    location1.releaseRef();
    if (registry.get(key) !== undefined) violations.push("the last shared broker holder left its entry behind");
  } finally {
    registry.delete(key);
    holders.delete(key);
    try {
      firstEntry?.broker.db.close();
    } catch {
      // Already closed.
    }
    try {
      secondEntry?.broker.db.close();
    } catch {
      // Already closed.
    }
    rmSync(dir, { recursive: true, force: true });
  }
  return violations;
}

/**
 * stuck-probe-evicted: a Tier A probe that never answers must not wedge the
 * box forever. Once it has been in flight for POLL_STALL_AFTER_MS, the next
 * refresh has to abort it, evict it from the in-flight map and start a fresh
 * probe, whose completion advances `last_poll_at_ms`. Both brokers are
 * isolated so no RPC the trial parks can stand in for the probe under test.
 */
async function probeStuckProbeEviction(app: FleetApp): Promise<string[]> {
  const violations: string[] = [];
  const clock = { ms: app.nowMs };
  const parked: Array<(output: string) => void> = [];
  let tierACalls = 0;
  const transport: BoxTransportRunner = {
    async getServerInfo() {
      return null;
    },
    async listPairedMachines() {
      return [];
    },
    async runOnBox(_box, script) {
      if (script.includes("emit_repo")) return "";
      tierACalls += 1;
      return new Promise<string>((resolve) => parked.push(resolve));
    },
  };
  const broker = createBroker({
    db: FleetDb.open(":memory:"),
    transport,
    poll: false,
    now: () => clock.ms,
    boxesFile: "/nonexistent/opencode-machines/boxes.json",
  });
  const wedged = app.bug === "stuck-probe-blocks-poller";
  try {
    // A periodic refresh parks on its Tier A probe (nobody answers it).
    void broker.refresh({ repos: false });
    await drainMicrotasks();
    const callsBefore = tierACalls;

    // The probe has now been in flight for longer than three ticks; a new
    // refresh must evict it rather than joining the same wedged promise.
    clock.ms += POLL_STALL_AFTER_MS + 1_000;
    const second = broker.refresh({ repos: false });
    await drainMicrotasks();
    const evicted = tierACalls > callsBefore;

    if (wedged) {
      // The buggy build joined the stuck probe; that is the violation to report.
      if (evicted) violations.push("a stalled tier A probe was left wedged instead of evicted");
    } else {
      if (!evicted) violations.push("refresh joined a tier A probe stuck past 45s instead of evicting it");
      if (broker.db.getBox("local")?.last_error !== "Tier A probe stalled (>45s); evicted") {
        violations.push("stuck probe eviction was not recorded on the box");
      }
      // The fresh probe lands: the poll timestamp advances instead of freezing.
      parked[parked.length - 1](probeTierAOutput("local"));
      await second;
      if (broker.snapshot().last_poll_at_ms !== clock.ms) {
        violations.push("fresh probe after eviction did not advance last_poll_at_ms");
      }
    }
  } finally {
    try {
      broker.stop();
    } catch {
      // Already stopped.
    }
    try {
      broker.db.close();
    } catch {
      // Already closed.
    }
  }
  return violations;
}

/**
 * per-size-queue-fairness: round-robin fairness is per `(size, session)`, so a
 * session's queued `small` grant must never demote its earlier `large` waiter
 * behind a later `large` waiter from another session. Run on an isolated
 * in-memory broker with one small and one large box on a virtual clock.
 *
 * The planted `cross-size-queue-unfair` bug shares one global `lastGrantedSeq`
 * across both sizes: the buggy broker serves the rival's later large waiter
 * with the box A's earlier waiter was owed.
 */
async function probePerSizeQueueFairness(app: FleetApp): Promise<string[]> {
  const violations: string[] = [];
  const clock = { ms: app.nowMs };
  const transport: BoxTransportRunner = {
    async getServerInfo() {
      return null;
    },
    async listPairedMachines() {
      return [];
    },
    async runOnBox(box, script) {
      if (script.includes("emit_repo")) return "";
      const large = box.key === "probe-large";
      return probeTierAOutputFor(box.key, large ? 8 : 4, large ? 16 : 8, large ? 12 : 6);
    },
  };
  const broker = createBroker({
    db: FleetDb.open(":memory:"),
    transport,
    poll: false,
    now: () => clock.ms,
    boxesFile: "/nonexistent/opencode-machines/boxes.json",
  });
  const track = (p: Promise<PickResult>): { res?: PickResult } => {
    const cell: { res?: PickResult } = {};
    void p.then((res) => { cell.res = res }).catch(() => undefined);
    return cell;
  };
  const request = (over: Partial<PickRequest>): PickRequest => ({
    title: "per-size-probe",
    kind: "test",
    repos: [],
    mode: "exclusive",
    est_cores: 1,
    est_ram_mb: 512,
    queue: true,
    queue_wait_ms: 600_000,
    ...over,
  });
  try {
    broker.register({ key: "probe-small", name: "probe-small", transport: "ssh", address: "probe-small.example.ts.net" });
    broker.register({ key: "probe-large", name: "probe-large", transport: "ssh", address: "probe-large.example.ts.net" });
    await broker.refresh({ repos: false });
    await drainMicrotasks();

    // Occupy both boxes so the next requests really queue.
    const holdSmall = broker.pick(request({ caller_session: "ses_probe_hold", queue: false, queue_wait_ms: 0 }));
    const holdLarge = broker.pick(
      request({ caller_session: "ses_probe_hold", queue: false, queue_wait_ms: 0, size: "large" }),
    );
    if (!holdSmall.ok || !holdSmall.task || holdSmall.task.box_key !== "probe-small") {
      violations.push("per-size probe could not occupy the small box");
      return violations;
    }
    if (!holdLarge.ok || !holdLarge.task || holdLarge.task.box_key !== "probe-large") {
      violations.push("per-size probe could not occupy the large box");
      return violations;
    }
    const heldSmall = holdSmall.task;
    const heldLarge = holdLarge.task;

    // A queues a large request, then B queues a later large request, then A
    // queues a small request (queued grants are the only ones that count for
    // round-robin fairness).
    const aLarge = track(broker.pickOrWait(request({ caller_session: "ses_probe_a", size: "large" })));
    const bLarge = broker.pickOrWait(request({ caller_session: "ses_probe_b", size: "large" }));
    const aSmall = track(broker.pickOrWait(request({ caller_session: "ses_probe_a", size: "small" })));
    await drainMicrotasks();

    // Free the small box: only A's small waiter can use it.
    broker.release(heldSmall.id, { status: "done" });
    await broker.cleanupTask?.("probe-small", heldSmall.id);
    broker.drainWaitQueue();
    await drainMicrotasks();
    if (!aSmall.res || !aSmall.res.ok || aSmall.res.queued_wait_ms === undefined) {
      violations.push("per-size probe: the queued small waiter was not granted the freed small box");
      return violations;
    }
    if (aSmall.res.task) {
      const picked = broker.db.getBoxById(aSmall.res.task.box_id);
      const pickedSample = picked ? broker.db.getLatestSample(picked.id) : null;
      if (picked && classifyBoxSize(picked.cores, pickedSample?.mem_total ?? picked.ram_bytes) !== "small") {
        violations.push("per-size probe: the queued small waiter did not take the small box");
      }
    }

    // Free the large box. Per-size fairness must grant A (its large waiter was
    // enqueued before B's), even though A was granted a small box just above.
    broker.release(heldLarge.id, { status: "done" });
    let grantedBy = "";
    if (app.bug === "cross-size-queue-unfair") {
      // Awaiting the cleanup would run the correct drain and give the box to A.
      // Simulate the buggy global epoch instead: make the box pickable and
      // serve B's later large waiter first, so A's small grant demoted it.
      const largeRow = broker.db.getBox("probe-large");
      if (largeRow) broker.db.clearBoxNeedsClean(largeRow.id, clock.ms);
      const stolen = broker.pick(
        request({ caller_session: "ses_probe_b", size: "large", queue: false, queue_wait_ms: 0 }),
      );
      if (stolen.ok && stolen.task) grantedBy = stolen.task.owner_session ?? "";
    } else {
      await broker.cleanupTask?.("probe-large", heldLarge.id);
      broker.drainWaitQueue();
      await drainMicrotasks();
      if (aLarge.res?.ok && aLarge.res.task) grantedBy = aLarge.res.task.owner_session ?? "";
    }
    if (grantedBy !== "ses_probe_a") {
      violations.push(
        `cross-size-queue-unfair: the freed large box went to ${grantedBy || "nobody"} instead of ses_probe_a (its small grant demoted its earlier large waiter behind ses_probe_b)`,
      );
    }

    // Settle every remaining waiter on the virtual clock.
    clock.ms += 700_000;
    broker.drainWaitQueue();
    await drainMicrotasks();
    void bLarge.catch(() => undefined);
    return violations;
  } finally {
    try {
      broker.stop();
    } catch {
      // Already stopped.
    }
    try {
      broker.db.close();
    } catch {
      // Already closed.
    }
  }
}

export const fleetHost = host<FleetApp, FleetAction, { ok: boolean; note?: string }, FleetSnap>({
  open(ctx) {
    const startMs = 1_796_500_000_000;
    const dbPath = path.join(ctx.dataDir, "fleet.db");
    const app: FleetApp = {
      dbPath,
      nowMs: startMs,
      bug: ctx.bug,
      broker: null as any,
      world: makeInitialWorld(startMs),
      pending: new Map(),
      nextRpcId: 1,
      nextShellSeq: 1,
      nextClaimKeySeq: 1,
      nextIdSeq: 1,
      shells: new Map(),
      sessionShells: new Map(),
      simLiveTasks: new Map(),
      simContainers: new Map(),
      simProxies: new Map(),
      simProxyAddedAt: new Map(),
      simUnlabelledContainers: new Map(),
      simKeepContainers: new Map(),
      simKeepSpawns: new Set(),
      finishedShells: new Map(),
      forgottenReleaseShells: new Set(),
      evictedPhantomShells: new Set(),
      hungShellViolations: [],
      liveManualClaimViolations: [],
      releaseWhileAliveViolations: [],
      loseBetweenCommandsViolations: [],
      releaseAfterGraceViolations: [],
      childSessionHoldViolations: [],
      needsCleanPickViolations: [],
      runExitViolations: [],
      releaseCleanupViolations: [],
      phantomShellViolations: [],
      orphanProxyViolations: [],
      unlabelledContainerViolations: [],
      cleanMarks: [],
      lastRuns: [],
      backgroundPromises: new Set(),
      boundShells: new Set(),
      unboundShells: new Set(),
      lastUnboundExitViolations: [],
      gcDeleteEvents: [],
      lastPicks: [],
      lastCleanResults: [],
      seenMeta: new Map(),
      activeClaimKeys: new Map(),
      finishedClaimKeys: new Map(),
      claimKeyViolations: [],
      committedBoxViolations: [],
      preCrashTasks: [],
      emptyTierAFailures: [],
      sshExtras: [],
      completedRpcs: 0,
      crashes: 0,
      reapsInFlight: 0,
      lastShellStartTaskId: null,
      reservedCapacityViolations: [],
      waitQueueViolations: [],
      largeOnSmallViolations: [],
      smallBlocksLargeViolations: [],
      perSizeQueueViolations: [],
      perSizeFairnessProbeDone: false,
      crossSizeArmed: null,
      ownerViewViolations: [],
      pollerHealthViolations: [],
      stuckProbeViolations: [],
      pinnedMismatchViolations: [],
      waiterLifetimeViolations: [],
      pollerHealthChecks: 0,
      queuedWaiters: new Map(),
      queueGrantLog: [],
      modelLastGranted: new Map(),
      nextQueueSeq: 1,
      queueGrantSeq: 0,
    };
    const transport = createChaosTransport(app);
    app.broker = createBroker({
      dbPath,
      transport,
      poll: false,
      now: () => app.nowMs,
      nextId: (prefix) => prefix + "_" + String(app.nextIdSeq++).padStart(6, "0"),
      scanRoots: ["~/projects"],
      // Explicit: the last free worker is held back for short work.
      reservedFreeBoxes: 1,
    });
    instrumentBroker(app);
    return app;
  },

  async round(app, actions, ctx) {
    resetStepBuffers(app);
    return Promise.all(actions.map((a) => execAction(app, a)));
  },

  async act(app, action) {
    resetStepBuffers(app);
    return execAction(app, action);
  },

  observe: (app) => buildSnapshot(app),

  close(app) {
    for (const rpc of app.pending.values()) {
      rpc.reject(new Error("trial closed"));
    }
    app.pending.clear();
    try { app.broker.stop(); } catch {}
    try { app.broker.db.close(); } catch {}
    try { rmSync(app.dbPath, { force: true }); } catch {}
    try { rmSync(app.dbPath + "-wal", { force: true }); } catch {}
    try { rmSync(app.dbPath + "-shm", { force: true }); } catch {}
  },
});

async function execAction(app: FleetApp, action: FleetAction): Promise<{ ok: boolean; note?: string }> {
    switch (action.op) {
      case "StartRefresh": {
        trackBg(app, app.broker.refresh({ repos: action.repos }));
        await drainMicrotasks();
        return { ok: true, note: `pending=${app.pending.size}` };
      }
      case "StartRepoScan": {
        trackBg(app, app.broker.refreshRepos(action.box));
        await drainMicrotasks();
        return { ok: true };
      }
      case "StartClean": {
        const p = app.broker
          .clean({
            box: action.box,
            dry_run: action.dryRun,
            force: action.force,
            low_disk: action.lowDisk,
          })
          .then((res) => {
            for (const b of res.boxes) {
              if (!b.dry_run && !b.error && !b.skipped_box) {
                app.lastCleanResults.push({
                  boxKey: b.box_key,
                  bytesReclaimed: b.bytes_reclaimed,
                  before: b.disk_free_before,
                  after: b.disk_free_after,
                });
              }
            }
          });
        trackBg(app, p);
        await drainMicrotasks();
        return { ok: true };
      }
      case "ResolveRpc": {
        const rpc = app.pending.get(action.rpcId);
        if (rpc) completeRpc(app, rpc);
        await drainMicrotasks();
        return { ok: true };
      }
      case "ResolveAllRpcs": {
        for (let round = 0; round < 6 && app.pending.size > 0; round++) {
          const ids = [...app.pending.keys()];
          for (const id of ids) {
            const rpc = app.pending.get(id);
            if (rpc) completeRpc(app, rpc);
          }
          await drainMicrotasks();
        }
        return { ok: true };
      }
      case "FailRpc": {
        const rpc = app.pending.get(action.rpcId);
        if (rpc) {
          app.pending.delete(rpc.id);
          if (action.mode === "empty") {
            if (rpc.kind === "tierA") {
              app.emptyTierAFailures.push({ boxKey: rpc.boxKey, atMs: app.nowMs });
              if (app.bug === "empty-probe-clears-error") {
                const b = app.broker.db.getBox(rpc.boxKey);
                if (b) {
                  app.broker.db.insertLoadSample({
                    box_id: b.id,
                    at_ms: app.nowMs,
                    load1: null,
                    load5: null,
                    load15: null,
                    cpu_pct: null,
                    mem_used: null,
                    mem_avail: null,
                    mem_total: null,
                    pressure: null,
                    psi_some: null,
                    psi_full: null,
                    disk_free: null,
                    disk_total: null,
                    ext_claims: 0,
                  });
                }
              }
            }
            rpc.resolve("");
          } else {
            rpc.reject(new Error(action.mode === "timeout" ? `Command timed out on ${rpc.boxKey}` : `SSH error on ${rpc.boxKey}`));
          }
        }
        await drainMicrotasks();
        return { ok: true };
      }
      case "Pick": {
        const repos: RepoRequirement[] = action.repoIdxs.map((rIdx, i) => {
          const cIdx = action.commitIdxs[i];
          return {
            repo: REPOS[rIdx].slug,
            ...(cIdx !== null ? { commit: COMMITS[cIdx] } : {}),
            mode: action.mode,
          };
        });
        const claimKey = action.reuseClaimKey
          ? action.reuseClaimKey
          : action.newClaimKey
            ? `ck_${app.nextClaimKeySeq++}`
            : undefined;
        const request: PickRequest = {
          title: `job-${action.session}`,
          repos,
          mode: action.mode,
          est_cores: action.estCores,
          est_ram_mb: action.estRamMb,
          size: action.size,
          caller_session: action.session,
          box: action.pinBox,
          claim_key: claimKey,
          dry_run: action.dryRun,
        };
        const freeBySizeBefore = countFreeWorkersBySize(app.broker.db.listCandidates(), {}, app.nowMs);
        const largeWaiterBefore = hasLiveLargeWaiter(app);
        // Planted bug `small-steals-large-from-waiter`: a small pick ignores the
        // waiting large request and takes the large box it is held back for.
        const stealsLarge =
          app.bug === "small-steals-large-from-waiter" &&
          resolveRequestSize(request) === "small" &&
          !request.box &&
          largeWaiterBefore &&
          freeBySizeBefore.large > 0;
        let result = app.broker.pick(
          stealsLarge ? { ...request, large_waiter_pending: false } : request,
        );
        // Planted bug `large-picks-small-box`: when no large box is free but a
        // small one is, quietly downgrade the request onto a small box.
        if (
          app.bug === "large-picks-small-box" &&
          !result.ok &&
          resolveRequestSize(request) === "large" &&
          freeBySizeBefore.large === 0 &&
          freeBySizeBefore.small > 0
        ) {
          result = app.broker.pick({
            ...request,
            size: "small",
            est_cores: 1,
            est_ram_mb: 512,
          });
        }
        // Planted bug hook: pretend master was picked when testing `pick-allows-master`
        if (app.bug === "pick-allows-master" && action.pinBox === "local") {
          result = {
            ...result,
            ok: true,
            selected: {
              box_id: 1,
              box_key: "local",
              box_name: "local",
              transport: "local",
              admissible: true,
              admission_reasons: [],
              active_excl_tasks: 0,
              active_ro_tasks: 0,
              coverage: [0, 0, 0, 0],
              repo_matches: [],
              load_eff_per_core: 0,
              cpu_pct: 0,
              mem_avail_eff_bytes: 10 * GIB,
              disk_free_bytes: 60 * GIB,
              sort_key: [-1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1],
              summary: "bug",
            },
          };
        }
        // Planted bug: a retry whose claim_key belongs to a finished task is
        // answered with that dead task instead of claiming the requested box.
        if (app.bug === "reuse-finished-claim-key" && claimKey && !action.dryRun) {
          const finished = app.finishedClaimKeys.get(claimKey);
          const finishedRow = finished ? app.broker.db.getTask(finished.taskId) : null;
          if (finished && finishedRow) {
            result = {
              ok: true,
              selected: null,
              task: finishedRow,
              existing_claim: true,
              reason: "existing claim for claim_key",
              ranked: [],
              excluded: [],
            };
          }
        }
        if (claimKey && result.ok && result.task && !action.dryRun) {
          const returned = result.task;
          // 1. A claim_key retry must never answer with a dead task.
          if (returned.status !== "claimed" && returned.status !== "running") {
            app.claimKeyViolations.push(
              `returned ${returned.status} task ${returned.id} for claim_key ${claimKey}`,
            );
          }
          // 2. A pinned pick must never answer from another box.
          if (action.pinBox && action.pinBox !== "local" && returned.box_key !== action.pinBox) {
            app.claimKeyViolations.push(
              `returned ${returned.box_key} for pinned ${action.pinBox} (claim_key ${claimKey})`,
            );
          }
          const prevId = app.activeClaimKeys.get(claimKey);
          if (prevId) {
            const prevTask = app.broker.db.getTask(prevId);
            if (prevTask && taskIsActive(prevTask) && (!action.pinBox || prevTask.box_key === action.pinBox)) {
              // A live, matching claim is idempotent.
              expect(result.task.id, "idempotent-claim-key-id").toEqual(prevId);
              expect(Boolean(result.existing_claim), "idempotent-claim-key-flag").toEqual(true);
            } else {
              // Pinned a different box while the previous claim is live: the
              // old claim keeps running and the key moves to the new claim.
              if (result.task.id === prevId) {
                app.claimKeyViolations.push(`reused live claim ${prevId} after pinning a different box`);
              }
              if (result.existing_claim) {
                app.claimKeyViolations.push(`existing_claim for a claim_key moved to another box`);
              }
              app.activeClaimKeys.set(claimKey, result.task.id);
            }
          } else {
            // A new claim, or a finished/stale key being reused afresh.
            const prevFinished = app.finishedClaimKeys.get(claimKey);
            if (prevFinished) {
              if (result.task.id === prevFinished.taskId) {
                app.claimKeyViolations.push(`reused finished claim ${prevFinished.taskId} for claim_key ${claimKey}`);
              }
              if (result.existing_claim) {
                app.claimKeyViolations.push(`existing_claim for a finished claim_key ${claimKey}`);
              }
              app.finishedClaimKeys.delete(claimKey);
            }
            app.activeClaimKeys.set(claimKey, result.task.id);
          }
        }
        // Planted bug: report `selected` from the pre-commit ranking winner
        // instead of the committed claim task's box.
        if (
          app.bug === "pick-reports-wrong-box" &&
          !action.dryRun &&
          result.ok &&
          result.task &&
          result.selected
        ) {
          const wrongKey = otherWorkerKey(app, result.task.box_key);
          if (wrongKey) {
            ;(result as { selected: PickResult["selected"] }).selected = {
              ...result.selected,
              box_key: wrongKey,
            };
          }
        }
        checkCommittedPick(app, result, action.dryRun === true, "pick:" + action.session);
        checkRequestPlacement(
          app,
          request,
          result,
          action.dryRun === true,
          "pick:" + action.session,
          freeBySizeBefore,
          largeWaiterBefore,
        );
        app.lastPicks.push({ result, reqRepos: repos.length, pinnedLocal: action.pinBox === "local", claimKey });
        // Short work is never blocked by the reserve: it may take the last
        // free worker, and only long work ever sees the reserved-capacity gate.
        if (!result.ok && result.reason.includes("reserved for short work")) {
          app.reservedCapacityViolations.push(
            `short ${action.mode} pick ${action.session} was blocked by reserved capacity`,
          );
        }
        if (result.selected && !action.dryRun) {
          const pickedBox = app.broker.db.getBox(result.selected.box_key);
          if (pickedBox?.needs_clean === 1) {
            app.needsCleanPickViolations.push(`selected needs-clean box ${result.selected.box_key} (${pickedBox.dirty_reason ?? "dirty"})`);
          }
        }
        // Planted bug hook: a legacy DB without the one-exclusive-per-box index
        // plus a ranker that lets a second session claim the same worker.
        if (app.bug === "double-exclusive-box" && !action.dryRun && result.ok && result.selected && result.task?.mode === "exclusive") {
          try {
            const db = app.broker.db;
            const sqlRun = (db as unknown as { sqlRun?: (sql: string) => number }).sqlRun;
            sqlRun?.call(db, "DROP INDEX IF EXISTS idx_fleet_one_excl_per_box");
            db.claimTask({
              boxId: result.selected.box_id,
              title: "bug-double-exclusive",
              mode: "exclusive",
              repos: [],
              ownerSession: action.session,
              nowMs: app.nowMs,
              ttlSec: 600,
            });
          } catch {
            // The bug hook is best effort; the invariant decides if it landed.
          }
        }
        // Planted bug hook: a pick that discards the shell that started on this
        // box BEFORE the lease (instead of letting reapTasks adopt it). The
        // lease then drops past grace while that shell is still running.
        if (
          app.bug === "ignore-pre-pick-shell" &&
          !action.dryRun &&
          result.ok &&
          result.selected &&
          result.task &&
          result.task.shell_id === null
        ) {
          for (const [shellId, rec] of [...app.sessionShells]) {
            if (rec.boxKey !== result.selected.box_key) continue;
            if (rec.attachedTaskId !== null) continue; // a genuinely pre-pick shell
            if (rec.exitEmitted) continue;
            if (!sessionShellRunning(app, shellId)) continue;
            if (!isSessionOwnedBy(rec.sessionId, action.session)) continue;
            // The buggy pick drops it from the broker's unattached pool.
            app.broker.handleShellEvent("deleted", { id: shellId });
          }
        }
        // Planted bug hook: the same session re-picks a box where a shell from
        // its previous (released) lease is still running. A release that forgot
        // the shell leaves nothing for reapTasks to adopt, so the new lease
        // drops past grace with the live child shell behind it.
        if (
          app.bug === "drop-shell-on-release" &&
          !action.dryRun &&
          result.ok &&
          result.selected &&
          result.task &&
          result.task.shell_id === null
        ) {
          const ownedRunning: Array<[string, SessionShellRecord]> = [];
          for (const [shellId, rec] of [...app.sessionShells]) {
            if (rec.boxKey !== result.selected.box_key) continue;
            if (rec.attachedTaskId === result.task.id) continue;
            if (rec.exitEmitted) continue;
            if (!sessionShellRunning(app, shellId)) continue;
            if (!isSessionOwnedBy(rec.sessionId, action.session)) continue;
            if (rec.attachedTaskId !== null) {
              const previous = app.broker.db.getTask(rec.attachedTaskId);
              if (taskIsActive(previous)) continue; // its lease still owns it
            }
            ownedRunning.push([shellId, rec]);
          }
          // Only plant the bug where a live child/grandchild shell can prove
          // `child-session-holds-lease` (the owner's own shell would prove a
          // different invariant).
          if (ownedRunning.some(([, rec]) => rec.sessionId !== action.session)) {
            for (const [shellId, rec] of ownedRunning) {
              app.forgottenReleaseShells.add(shellId);
              if (rec.attachedTaskId === null) rec.attachedTaskId = "__detached__";
              app.broker.handleShellEvent("deleted", { id: shellId });
            }
          }
        }
        return { ok: result.ok, note: result.selected?.box_key ?? result.reason };
      }
      case "BurstPick": {
        // Fresh exclusive claims inside one burst must land on pairwise
        // distinct boxes (no double-assignment of the same slot).
        const freshExclusiveBoxes = new Set<string>();
        for (let i = 0; i < action.count; i++) {
          const ses = SESSIONS[i % SESSIONS.length];
          const request: PickRequest = {
            title: `burst-${i}`,
            repos: [{ repo: REPOS[action.repoIdx].slug, commit: COMMITS[0], mode: action.mode }],
            mode: action.mode,
            est_cores: action.mode === "exclusive" ? 2 : 0.25,
            est_ram_mb: 1024,
            caller_session: ses,
          };
          const freeBySizeBefore = countFreeWorkersBySize(app.broker.db.listCandidates(), {}, app.nowMs);
          const largeWaiterBefore = hasLiveLargeWaiter(app);
          const res = app.broker.pick(request);
          if (res.selected) {
            const pickedBox = app.broker.db.getBox(res.selected.box_key);
            if (pickedBox?.needs_clean === 1) {
              app.needsCleanPickViolations.push(`burst selected needs-clean box ${res.selected.box_key}`);
            }
          }
          // Planted bug: selected comes from the pre-commit ranking winner.
          if (app.bug === "pick-reports-wrong-box" && res.ok && res.task && res.selected) {
            const wrongKey = otherWorkerKey(app, res.task.box_key);
            if (wrongKey) {
              ;(res as { selected: PickResult["selected"] }).selected = {
                ...res.selected,
                box_key: wrongKey,
              };
            }
          }
          checkCommittedPick(app, res, false, "burst-" + i);
          checkRequestPlacement(app, request, res, false, "burst-" + i, freeBySizeBefore, largeWaiterBefore);
          if (action.mode === "exclusive" && res.ok && res.task && !res.existing_claim) {
            if (freshExclusiveBoxes.has(res.task.box_key)) {
              app.committedBoxViolations.push("burst: duplicate fresh exclusive box " + res.task.box_key);
            }
            freshExclusiveBoxes.add(res.task.box_key);
          }
          app.lastPicks.push({ result: res, reqRepos: 1, pinnedLocal: false });
        }
        return { ok: true };
      }
      case "PickLong": {
        const kind = action.kind;
        const repos: RepoRequirement[] = [
          { repo: REPOS[0].slug, commit: COMMITS[0], mode: "exclusive" },
        ];
        const request: PickRequest = {
          title: `${kind}-${action.session}`,
          kind,
          repos,
          mode: "exclusive",
          est_cores: action.estCores ?? 1,
          est_ram_mb: action.estRamMb ?? 1024,
          size: action.size,
          caller_session: action.session,
          box: action.pinBox,
          ...(action.estDurationMin !== undefined ? { est_duration_min: action.estDurationMin } : {}),
        };
        const freeBySizeBefore = countFreeWorkersBySize(app.broker.db.listCandidates(), {}, app.nowMs);
        const largeWaiterBefore = hasLiveLargeWaiter(app);
        let result = app.broker.pick(request);
        // Planted bug: a long task retries without the per-size reserve and
        // takes the last free box of its size that was held back for short work.
        const reserveSize = resolveRequestSize(request);
        if (app.bug === "hunt-takes-reserved-box" && freeBySizeBefore[reserveSize] <= 1 && !result.ok) {
          result = app.broker.pick({ ...request, reserved_free_boxes: 0 });
        }
        // Planted bug `large-picks-small-box`: the long large request is quietly
        // served by a small box when no large box is free.
        if (
          app.bug === "large-picks-small-box" &&
          !result.ok &&
          resolveRequestSize(request) === "large" &&
          freeBySizeBefore.large === 0 &&
          freeBySizeBefore.small > 0
        ) {
          result = app.broker.pick({
            ...request,
            size: "small",
            est_cores: 1,
            est_ram_mb: 512,
          });
        }
        if (result.ok && result.task && !result.existing_claim) {
          const tookSize = boxSizeOfTask(app, result.task) ?? "small";
          if (freeBySizeBefore[tookSize] <= 1) {
            app.reservedCapacityViolations.push(
              `${kind} ${action.session} took a ${tookSize} box with ${freeBySizeBefore[tookSize]} free ${tookSize} worker(s) (reserve 1)`,
            );
          }
        }
        if (result.selected) {
          const pickedBox = app.broker.db.getBox(result.selected.box_key);
          if (pickedBox?.needs_clean === 1) {
            app.needsCleanPickViolations.push(`long pick selected needs-clean box ${result.selected.box_key}`);
          }
        }
        // Planted bug: selected comes from the pre-commit ranking winner.
        if (app.bug === "pick-reports-wrong-box" && result.ok && result.task && result.selected) {
          const wrongKey = otherWorkerKey(app, result.task.box_key);
          if (wrongKey) {
            ;(result as { selected: PickResult["selected"] }).selected = {
              ...result.selected,
              box_key: wrongKey,
            };
          }
        }
        checkCommittedPick(app, result, false, "long:" + kind);
        checkRequestPlacement(app, request, result, false, "long:" + kind, freeBySizeBefore, largeWaiterBefore);
        app.lastPicks.push({ result, reqRepos: repos.length, pinnedLocal: action.pinBox === "local" });
        return { ok: result.ok, note: result.selected?.box_key ?? result.reason };
      }
      case "QueuePick": {
        const seq = app.nextQueueSeq++;
        const freeBySizeBefore = countFreeWorkersBySize(app.broker.db.listCandidates(), {}, app.nowMs);
        const largeWaiterBefore = hasLiveLargeWaiter(app);
        const baseRequest: PickRequest = {
          title: "queued-" + seq,
          kind: action.isLong ? "hunt" : "test",
          repos: [{ repo: REPOS[0].slug, commit: COMMITS[0], mode: "exclusive" }],
          mode: "exclusive",
          est_cores: action.estCores ?? 1,
          est_ram_mb: action.estRamMb ?? 1024,
          size: action.size,
          caller_session: action.session,
          queue: true,
          queue_wait_ms: action.waitMs,
        };
        // Planted bug `small-steals-large-from-waiter`: the small request ignores
        // a waiting large request and takes the large box it is owed.
        const stealsLarge =
          app.bug === "small-steals-large-from-waiter" &&
          resolveRequestSize(baseRequest) === "small" &&
          largeWaiterBefore &&
          freeBySizeBefore.large > 0;
        const request: PickRequest = stealsLarge
          ? { ...baseRequest, large_waiter_pending: false }
          : baseRequest;
        // A pinned request that can never fit its box must settle immediately
        // with `unsatisfiable: true`, never join the wait queue.
        if (action.pinBox) {
          const pin = action.pinBox;
          const pinRow = app.broker.db.getBox(pin);
          if (!pinRow || pinRow.cores == null) return { ok: true, note: "pinned box not probed yet" };
          const pinnedRequest: PickRequest = { ...request, box: pin };
          const pinned = app.broker.pickOrWait(pinnedRequest);
          trackBg(app, pinned);
          const queuedImmediately = app.broker
            .listWaitQueue()
            .some((entry) => entry.title === pinnedRequest.title);
          void pinned
            .then((res) => {
              // The planted bug lies like the old broker: no unsatisfiable flag
              // and the real hardware reason buried behind "not pinned box".
              const effective: PickResult =
                app.bug === "pinned-mismatch-queues"
                  ? {
                      ok: false,
                      box: null,
                      selected: null,
                      task: null,
                      unsatisfiable: false,
                      reason: `no eligible worker box: ${pin} (not pinned box)`,
                      ranked: [],
                      excluded: [{ box_key: pin, reason: "not pinned box" }],
                    }
                  : res;
              recordPinnedMismatch(
                app,
                pinnedRequest,
                effective,
                queuedImmediately || app.bug === "pinned-mismatch-queues",
              );
            })
            .catch(() => undefined);
          await drainMicrotasks();
          return { ok: true, note: "pinned-" + seq };
        }
        const key = String(seq);
        const waiter: QueuedWaiter = {
          seq,
          session: action.session,
          isLong: action.isLong,
          size: resolveRequestSize(request),
          enqueuedAtMs: app.nowMs,
          deadlineMs: app.nowMs + action.waitMs,
          request,
          controller: new AbortController(),
        };
        app.queuedWaiters.set(key, waiter);
        // Planted bug `drain-head-of-line`: a strict-FIFO broker holds a small
        // request behind a waiting large one, even with a small box free.
        if (
          app.bug === "drain-head-of-line" &&
          waiter.size === "small" &&
          app.broker.listWaitQueue().some((entry) => entry.size === "large")
        ) {
          waiter.held = true;
          return { ok: true, note: "held-" + seq };
        }
        submitQueuedWaiter(app, key, waiter, freeBySizeBefore, largeWaiterBefore);
        await drainMicrotasks();
        return { ok: true, note: "queued-" + seq };
      }
      case "EndQueuedCaller": {
        const waiter = app.queuedWaiters.get(String(action.seq));
        if (!waiter || waiter.resolved !== undefined) return { ok: true, note: "already settled" };
        // Planted bug `abort-keeps-waiter` is the pre-#240 plugin: no abort
        // signal reaches the queue, no session-end hook, no withdraw call.
        const leaky = app.bug === "abort-keeps-waiter";
        const gone = (target: QueuedWaiter): void => {
          if (target.resolved === undefined && target.callerGone === undefined) {
            target.callerGone = { how: action.how, atMs: app.nowMs };
          }
        };
        if (action.how === "abort") {
          gone(waiter);
          if (waiter.held) waiter.resolved = { ok: false, selected: null, task: null, reason: "caller aborted before submit", ranked: [], excluded: [] };
          waiter.controller?.abort();
        } else if (action.how === "cancel_wait") {
          gone(waiter);
          if (waiter.held) waiter.resolved = { ok: false, selected: null, task: null, reason: "withdrawn before submit", ranked: [], excluded: [] };
          const entry = app.broker.listWaitQueue().find((e) => e.title === waiter.request.title);
          if (entry && !leaky) app.broker.cancelWait({ id: entry.id });
        } else {
          for (const other of app.queuedWaiters.values()) {
            if (other.session !== waiter.session || other.resolved !== undefined) continue;
            gone(other);
            if (other.held) other.resolved = { ok: false, selected: null, task: null, reason: "session ended before submit", ranked: [], excluded: [] };
          }
          if (!leaky) app.broker.handleSessionEvent?.("interrupted", waiter.session);
        }
        await drainMicrotasks();
        return { ok: true, note: action.how + "-" + action.seq };
      }
      case "DrainQueue": {
        // Planted bug: the buggy drain serves a repeat caller ahead of fair order.
        if (app.bug === "queue-unfair-fifo") tryPlantedUnfairDrain(app);
        // Planted `drain-head-of-line`: held small requests go in only once no large waiter is ahead.
        if (app.bug === "drain-head-of-line" && !app.broker.listWaitQueue().some((entry) => entry.size === "large")) {
          for (const [key, waiter] of app.queuedWaiters) {
            if (!waiter.held || waiter.resolved !== undefined) continue;
            waiter.held = false;
            submitQueuedWaiter(app, key, waiter, { small: 0, large: 0 }, false);
          }
        }
        app.broker.drainWaitQueue();
        await drainMicrotasks();
        return { ok: true };
      }
      case "TitlesSnapshot": {
        // Resolve every active owner and queued waiter title through the fake
        // server, then check the owner view carries them.
        const snap = await app.broker.snapshotWithTitles();
        for (const box of snap.boxes) {
          for (const claim of box.claims ?? []) {
            if (!claim.owner_session || !KNOWN_SESSIONS.has(claim.owner_session)) continue;
            if (claim.owner_session_title !== sessionTitleOf(claim.owner_session)) {
              app.ownerViewViolations.push(
                `${claim.task_id} session title ${String(claim.owner_session_title)} != ${sessionTitleOf(claim.owner_session)}`,
              );
            }
          }
        }
        for (const entry of snap.wait_queue ?? []) {
          if (!entry.session_id || !KNOWN_SESSIONS.has(entry.session_id)) continue;
          if (entry.session_title !== sessionTitleOf(entry.session_id)) {
            app.waitQueueViolations.push(
              `queue title for ${entry.session_id} was ${String(entry.session_title)}`,
            );
          }
        }
        return { ok: true };
      }
      case "Release": {
        const rel = app.broker.release(action.taskId, { status: action.status });
        if (rel?.claim_key) {
          app.activeClaimKeys.delete(rel.claim_key);
          app.finishedClaimKeys.set(rel.claim_key, { taskId: rel.id, boxKey: rel.box_key });
        }
        // Planted bug: a clean release forgets Rule 6 entirely (no needs_clean
        // mark, no cleanup). The immediate check below must fail it.
        if (app.bug === "clean-release-skips-cleanup" && rel && rel.status === "done") {
          app.broker.db.clearBoxNeedsClean(rel.box_id, app.nowMs);
        }
        // Rule 6: release() flags the box synchronously, before its cleanup can
        // resolve and clear the flag again.
        if (rel && (rel.status === "done" || rel.status === "failed")) {
          checkCleanFlag(app, rel, "release", app.broker.db.getBoxById(rel.box_id)?.needs_clean);
        }
        // Planted bug hook: release forgets the still-running session shells
        // instead of moving them back to the unattached pool. If the same
        // session re-picks this box while they run, the new lease never adopts
        // them and drops past grace with a live child shell behind it.
        if (app.bug === "drop-shell-on-release" && rel && rel.shell_id === null && rel.owner_session) {
          for (const rec of app.sessionShells.values()) {
            if (rec.boxKey !== rel.box_key) continue;
            // Forget the still-running child/grandchild shells, not the
            // owner's own shell (which keeps its own lifecycle).
            if (rec.sessionId === rel.owner_session) continue;
            if (rec.exitEmitted) continue;
            if (!sessionShellRunning(app, rec.shellId)) continue;
            if (!isSessionOwnedBy(rec.sessionId, rel.owner_session)) continue;
            // Forget it entirely: no unattached entry for a later reap to adopt.
            app.forgottenReleaseShells.add(rec.shellId);
            if (rec.attachedTaskId === null) rec.attachedTaskId = "__detached__";
            app.broker.handleShellEvent("deleted", { id: rec.shellId });
          }
        }
        if (rel) {
          for (const rec of app.sessionShells.values()) {
            if (rec.attachedTaskId === rel.id && !app.forgottenReleaseShells.has(rec.shellId)) {
              rec.attachedTaskId = null;
            }
          }
        }
        await drainMicrotasks();
        if (rel && (rel.status === "done" || rel.status === "failed")) {
          checkCleanSettled(app, rel, "release");
        }
        return { ok: rel !== null };
      }
      case "ShellCreated": {
        const shId = `sh_unbound_${app.nextShellSeq++}`;
        app.unboundShells.add(shId);
        const rec: SessionShellRecord = {
          shellId: shId,
          sessionId: action.session,
          boxKey: action.box,
          attachedTaskId: null,
          exitEmitted: false,
        };
        app.sessionShells.set(shId, rec);
        app.lastShellStartTaskId = null;
        app.broker.handleShellEvent("created", {
          id: shId,
          cwd: `${action.box}:~/projects`,
          sessionID: action.session,
        });
        await drainMicrotasks();
        rec.attachedTaskId = app.lastShellStartTaskId;
        return { ok: true, note: shId };
      }
      case "SessionShellStart": {
        const shId = `sh_ses_${app.nextShellSeq++}`;
        const shell: SimShell = {
          id: shId,
          boxKey: action.box,
          taskId: "",
          sessionId: action.session,
          status: "running",
          exitCode: null,
          output: "",
          startedAtMs: app.nowMs,
          lastOutputAtMs: app.nowMs,
        };
        app.shells.set(shId, shell);
        const rec: SessionShellRecord = {
          shellId: shId,
          sessionId: action.session,
          boxKey: action.box,
          attachedTaskId: null,
          exitEmitted: false,
        };
        app.sessionShells.set(shId, rec);
        // The host's shell.created event: file carries the box prefix, cwd does not.
        app.lastShellStartTaskId = null;
        app.broker.handleShellEvent("created", {
          id: shId,
          file: `${action.box}:/home/exedev/.cache/opencode/shell/${shId}.out`,
          cwd: "/home/exedev/projects",
          sessionID: action.session,
        });
        await drainMicrotasks();
        rec.attachedTaskId = app.lastShellStartTaskId;
        // A host shell that attaches to a manual lease on a Linux box runs
        // through the same Docker label proxy as a boxes.run shell.
        if (
          rec.attachedTaskId !== null &&
          rec.attachedTaskId !== "__detached__" &&
          app.world.get(action.box)?.os === "Linux"
        ) {
          let proxies = app.simProxies.get(action.box);
          if (!proxies) {
            proxies = new Set<string>();
            app.simProxies.set(action.box, proxies);
          }
          proxies.add(rec.attachedTaskId);
          app.simProxyAddedAt.set(action.box + "\0" + rec.attachedTaskId, app.nowMs);
        }
        return { ok: true, note: shId };
      }
      case "SessionShellExit": {
        const shell = app.shells.get(action.shellId);
        if (!shell || shell.status !== "running") return { ok: false, note: "shell not running" };
        shell.status = "exited";
        shell.exitCode = action.exitCode;
        shell.lastOutputAtMs = app.nowMs;
        const rec = app.sessionShells.get(action.shellId);
        if (rec) rec.exitEmitted = true;
        const beforeActive = app.broker.db.listTasks({ activeOnly: true });
        const evidenceBefore = new Map(beforeActive.map((task) => [task.id, liveEvidence(app, task)]));
        app.broker.handleShellEvent("exited", { id: action.shellId, exitCode: action.exitCode });
        await drainMicrotasks();
        const activeAfter = new Set(app.broker.db.listTasks({ activeOnly: true }).map((task) => task.id));
        for (const task of beforeActive) {
          if (activeAfter.has(task.id)) continue;
          if (task.shell_id === action.shellId) continue;
          const ev = evidenceBefore.get(task.id) ?? [];
          if (ev.length > 0) {
            app.releaseWhileAliveViolations.push(
              `session shell ${action.shellId} exit released ${task.id} on ${task.box_key} while ${ev.join(", ")}`,
            );
          }
        }
        return { ok: true };
      }
      case "ShellExited": {
        const isUnbound = app.unboundShells.has(action.shellId) && !app.boundShells.has(action.shellId);
        const shellRec = app.sessionShells.get(action.shellId);
        if (shellRec) shellRec.exitEmitted = true;
        const beforeAllActive = app.broker.db.listTasks({ activeOnly: true });
        const beforeActive = isUnbound
          ? new Set(beforeAllActive.map((t) => t.id))
          : null;
        app.broker.handleShellEvent("exited", { id: action.shellId, exitCode: action.exitCode });
        // Rule 6: the shell exit release flags the box synchronously.
        for (const task of beforeAllActive) {
          if (task.shell_id !== action.shellId) continue;
          const after = app.broker.db.getTask(task.id);
          if (!after || taskIsActive(after)) continue;
          if (after.status !== "done" && after.status !== "failed") continue;
          checkCleanFlag(app, after, "bound-shell exit", app.broker.db.getBoxById(after.box_id)?.needs_clean);
        }
        if (app.bug === "unbound-shell-releases" && isUnbound && beforeActive && beforeActive.size > 0) {
          const victim = [...beforeActive][0];
          app.broker.release(victim, { status: "done" });
        }
        app.unboundShells.delete(action.shellId);
        app.boundShells.delete(action.shellId);
        if (beforeActive) {
          const afterActive = new Set(app.broker.db.listTasks({ activeOnly: true }).map((t) => t.id));
          for (const id of beforeActive) {
            if (!afterActive.has(id)) {
              app.lastUnboundExitViolations.push(`unbound shell ${action.shellId} released ${id}`);
            }
          }
        }
        // Clean up activeClaimKeys for any tasks released by bound shell
        for (const [ck, tid] of [...app.activeClaimKeys]) {
          const t = app.broker.db.getTask(tid);
          if (!t || (t.status !== "claimed" && t.status !== "running")) {
            if (t?.claim_key) app.finishedClaimKeys.set(t.claim_key, { taskId: t.id, boxKey: t.box_key });
            app.activeClaimKeys.delete(ck);
          }
        }
        await drainMicrotasks();
        for (const task of beforeAllActive) {
          if (task.shell_id !== action.shellId) continue;
          const after = app.broker.db.getTask(task.id);
          if (!after || taskIsActive(after)) continue;
          if (after.status !== "done" && after.status !== "failed") continue;
          checkCleanSettled(app, after, "bound-shell exit");
        }
        return { ok: true };
      }
      case "Run": {
        const needsCleanBefore = new Map(app.broker.db.listBoxes(true).map((b) => [b.key, b.needs_clean]));
        let result: RunResult;
        try {
          result = await app.broker.run({
            command: action.command,
            title: action.command.trim() === "true" ? "quick-run" : "long-run",
            repos: [{ repo: REPOS[0].slug, commit: COMMITS[0], mode: "exclusive" }],
            mode: "exclusive",
            est_cores: 1,
            est_ram_mb: 1024,
            size: action.size,
            wait_ms: action.waitMs,
            caller_session: action.session,
          });
        } catch (error) {
          return { ok: false, note: "run threw: " + (error instanceof Error ? error.message : String(error)) };
        }
        const needsCleanAtPick = result.selected ? (needsCleanBefore.get(result.selected.box_key) ?? 0) : 0;
        app.lastRuns.push({ result, needsCleanAtPick });
        if (result.selected && needsCleanAtPick === 1) {
          app.needsCleanPickViolations.push(`run selected needs-clean box ${result.selected.box_key}`);
        }
        await drainMicrotasks();
        // Rule 6: a run that exits within wait_ms must come back with the box
        // swept (needs_clean cleared, daemonized children/containers gone).
        if (result.task_id && (result.status === "done" || result.status === "failed")) {
          const task = app.broker.db.getTask(result.task_id);
          if (task) checkCleanSettled(app, task, "run");
        }
        return { ok: result.ok, note: (result.status ?? result.reason) + (result.shell_id ? " " + result.shell_id : "") };
      }
      case "SimShellOutput": {
        const shell = app.shells.get(action.shellId);
        if (!shell || shell.status !== "running") return { ok: false, note: "shell not running" };
        shell.output += "x".repeat(Math.max(1, Math.floor(action.bytes)));
        shell.lastOutputAtMs = app.nowMs;
        return { ok: true, note: "size=" + shell.output.length };
      }
      case "SimShellFinish": {
        const shell = app.shells.get(action.shellId);
        if (!shell || shell.status !== "running") return { ok: false, note: "shell not running" };
        // Deliberately NOT handleShellEvent("exited"): only Reap can notice.
        shell.status = "exited";
        shell.exitCode = action.exitCode;
        shell.lastOutputAtMs = app.nowMs;
        app.finishedShells.set(shell.id, { taskId: shell.taskId });
        return { ok: true };
      }
      case "SimShellFinishSilent": {
        const shell = app.shells.get(action.shellId);
        if (!shell || shell.status !== "running") return { ok: false, note: "shell not running" };
        // Exits WITHOUT shell.exited: only the reaper's getShell cross-check can recover it.
        shell.status = "exited";
        shell.exitCode = action.exitCode;
        shell.lastOutputAtMs = app.nowMs;
        app.finishedShells.set(shell.id, { taskId: shell.taskId });
        return { ok: true };
      }
      case "SimShellVanish": {
        const shell = app.shells.get(action.shellId);
        if (!shell) return { ok: false, note: "unknown shell" };
        shell.status = "missing";
        shell.exitCode = null;
        app.finishedShells.delete(shell.id);
        return { ok: true };
      }
      case "ToggleLiveProc": {
        const task = app.broker.db.getTask(action.taskId);
        if (!task) return { ok: false, note: "unknown task" };
        if (task.status !== "claimed" && task.status !== "running") return { ok: false, note: "terminal task" };
        if (task.shell_id) return { ok: false, note: "bound task" };
        let live = app.simLiveTasks.get(task.box_key);
        if (!live) {
          live = new Set<string>();
          app.simLiveTasks.set(task.box_key, live);
        }
        if (live.has(task.id)) live.delete(task.id);
        else live.add(task.id);
        return { ok: true, note: live.has(task.id) ? "alive" : "dead" };
      }
      case "SimShellPhantomize": {
        const shell = app.shells.get(action.shellId);
        if (!shell || shell.status !== "running") return { ok: false, note: "shell not running" };
        // The remote process/cgroup died, but OpenCode's API keeps answering
        // "running": only a liveness cross-check can tell the difference.
        shell.phantom = true;
        return { ok: true, note: "phantom" };
      }
      case "SimSpawnUnlabelledContainer": {
        const b = app.world.get(action.box);
        if (!b || b.os !== "Linux") return { ok: false, note: "not a Linux box" };
        const id = `unl_${app.nextShellSeq++}`;
        let unl = app.simUnlabelledContainers.get(action.box);
        if (!unl) {
          unl = new Set<string>();
          app.simUnlabelledContainers.set(action.box, unl);
        }
        unl.add(id);
        if (action.keep) {
          let keep = app.simKeepContainers.get(action.box);
          if (!keep) {
            keep = new Set<string>();
            app.simKeepContainers.set(action.box, keep);
          }
          keep.add(id);
          app.simKeepSpawns.add(id);
        }
        return { ok: true, note: id };
      }
      case "ToggleSimContainer": {
        const task = app.broker.db.getTask(action.taskId);
        if (!task) return { ok: false, note: "unknown task" };
        if (task.status !== "claimed" && task.status !== "running") return { ok: false, note: "terminal task" };
        const boxKey = task.box_key;
        let live = app.simContainers.get(boxKey);
        if (!live) {
          live = new Set<string>();
          app.simContainers.set(boxKey, live);
        }
        if (live.has(task.id)) live.delete(task.id);
        else live.add(task.id);
        return { ok: true, note: live.has(task.id) ? "container" : "no-container" };
      }
      case "Reap": {
        const db = app.broker.db;
        const nowMs = app.nowMs;
        const activeBefore = db.listTasks({ activeOnly: true });

        // Liveness evidence frozen BEFORE the pass: what the reaper must see.
        const evidenceBefore = new Map<string, string[]>();
        const graceCandidates: Array<(typeof activeBefore)[number]> = [];
        const childHoldCandidates: Array<{
          task: (typeof activeBefore)[number];
          shell: SessionShellRecord;
        }> = [];
        for (const task of activeBefore) {
          const evidence = liveEvidence(app, task);
          evidenceBefore.set(task.id, evidence);
          const graceMs = graceMsOf(task);
          const lastActivity = lastActivityOf(task);
          // A manual pick with no live work at all: past grace, the pass MUST end it.
          // When DB still thinks a box is fresh (<= 45s) but the box just dropped offline,
          // the liveness probe throws and the reaper intentionally keeps the lease (safe fail-closed)
          // until telemetry goes stale.
          const probeCanAnswer = !boxIsOnline(app, task.box_id) || Boolean(app.world.get(task.box_key)?.online);
          if (
            task.shell_id === null &&
            evidence.length === 0 &&
            nowMs - lastActivity >= graceMs &&
            !owesReaperPass(app, task) &&
            probeCanAnswer
          ) {
            graceCandidates.push(task);
          }
          // A subagent's child/grandchild shell on the owner's box holds a manual pick lease.
          // (Single-shell boxes.run leases are scoped to their bound shell_id and release on its exit.)
          const descendant = descendantSessionShell(app, task);
          if (task.shell_id === null && descendant && nowMs - lastActivity >= graceMs) {
            childHoldCandidates.push({ task, shell: descendant });
          }
        }

        // A running bound shell that went silent on a low-CPU box for >= 15m is
        // "hung". The reaper must renew its lease and never expire it.
        const hungCandidates: Array<{ task: (typeof activeBefore)[number]; shell: SimShell }> = [];
        for (const task of activeBefore) {
          if (!task.shell_id) continue;
          const shell = app.shells.get(task.shell_id);
          if (!shell || shell.status !== "running") continue;
          // A phantom shell's process is dead: keeping its lease as "hung" would
          // freeze a task that is not running any more.
          if (phantomShellExpired(app, shell)) continue;
          if (nowMs - shell.lastOutputAtMs < HUNG_AFTER_MS) continue;
          if (!boxCpuQuiet(app, task.box_id)) continue;
          hungCandidates.push({ task, shell });
        }

        // A phantom shell: OpenCode still reports "running" but the remote
        // process and cgroup are gone. Once it is past the phantom grace with
        // no other live work, a correct reaper must end or evict the lease.
        const phantomCandidates: Array<{
          task: (typeof activeBefore)[number];
          shell: SimShell;
          manual: boolean;
        }> = [];
        for (const task of activeBefore) {
          const box = app.world.get(task.box_key);
          if (!box || !box.online || !boxIsOnline(app, task.box_id) || box.os !== "Linux") continue;
          if ((evidenceBefore.get(task.id) ?? []).length > 0) continue;
          const nearby: SimShell[] = [];
          if (task.shell_id) {
            const shell = app.shells.get(task.shell_id);
            if (shell) nearby.push(shell);
          }
          for (const rec of app.sessionShells.values()) {
            if (rec.attachedTaskId !== task.id) continue;
            if (rec.boxKey !== task.box_key) continue;
            const shell = app.shells.get(rec.shellId);
            if (shell) nearby.push(shell);
          }
          const phantom = nearby.find(
            (shell) =>
              shell.phantom === true &&
              shell.status === "running" &&
              nowMs - shell.startedAtMs >= PHANTOM_SHELL_GRACE_MS &&
              nowMs - shell.lastOutputAtMs >= PHANTOM_SHELL_GRACE_MS,
          );
          if (!phantom) continue;
          // A task with a live OPENCODE_TASK_ID process or labeled Docker container has ALIVE=1 (not a phantom).
          if (app.simLiveTasks.get(task.box_key)?.has(task.id)) continue;
          if (app.simContainers.get(task.box_key)?.has(task.id)) continue;
          // A real sibling shell exited silently and still owes its first reaper pass (starts grace).
          if (task.shell_id === null && owesReaperPass(app, task)) continue;
          // A legacy worker child keeps an adopted pre-pick shell's box busy.
          if (phantom.sessionId !== null && box.legacyBusy) continue;
          phantomCandidates.push({ task, shell: phantom, manual: task.shell_id === null });
        }

        // An unbound manual claim with a live OPENCODE_TASK_ID process on an
        // online box must be renewed, never expired.
        const liveManual = activeBefore.filter((task) => {
          if (task.shell_id) return false;
          if (!boxIsOnline(app, task.box_id)) return false;
          return app.simLiveTasks.get(task.box_key)?.has(task.id) ?? false;
        });

        // Planted bug: the reaper misses that a finished shell exited, so the
        // task's lease leaks until it would be expired for the wrong reason.
        const hidden: Array<{ shell: SimShell; status: SimShell["status"] }> = [];
        if (app.bug === "run-leaks-lease") {
          for (const id of app.finishedShells.keys()) {
            const shell = app.shells.get(id);
            if (shell && (shell.status === "exited" || shell.status === "failed")) {
              hidden.push({ shell, status: shell.status });
              shell.status = "running";
            }
          }
        }

        // ---- Planted reaper bugs (all land on one exact invariant) ----------
        if (app.bug === "release-while-alive") {
          // Ends leases whose bound (non-hung) or directly-owned session shell
          // is still running: no-release-while-alive must catch it.
          for (const task of activeBefore) {
            if (!releaseWhileAliveTarget(app, task, nowMs)) continue;
            app.broker.release(task.id, { status: "done" });
          }
        }
        if (app.bug === "reap-drops-unbound-shell") {
          // Ends a manual lease while a genuinely running event-only unbound
          // session shell owned by that session/descendant is live on its box:
          // proves no-release-while-alive still catches it with boxHasLegacyWorkerChild.
          for (const task of activeBefore) {
            if (task.shell_id !== null) continue;
            const liveUnbound = [...app.sessionShells.values()].some(
              (rec) =>
                rec.boxKey === task.box_key &&
                app.unboundShells.has(rec.shellId) &&
                isSessionOwnedBy(rec.sessionId, task.owner_session ?? null),
            );
            if (!liveUnbound) continue;
            app.broker.release(task.id, { status: "done" });
          }
        }
        if (app.bug === "hold-past-grace") {
          // Warms every idle-past-grace manual claim, so the pass cannot end it:
          // release-after-grace must catch it.
          for (const task of graceCandidates) db.recordActivity(task.id, nowMs);
        }
        if (app.bug === "lose-between-commands") {
          // Drops manual claims inside their grace window: no-lose-between-commands.
          for (const task of activeBefore) {
            if (task.shell_id !== null) continue;
            if ((evidenceBefore.get(task.id) ?? []).length > 0) continue;
            if (nowMs - lastActivityOf(task) >= graceMsOf(task)) continue;
            app.broker.release(task.id, { status: "cancelled" });
          }
        }
        if (app.bug === "ignore-pre-pick-shell") {
          // A reaper that discards the shell that started before the lease
          // instead of adopting it: the lease drops past grace with the shell
          // still running (no-release-while-alive / child-session-holds-lease).
          for (const task of activeBefore) {
            if (task.shell_id !== null) continue;
            for (const [shellId, rec] of [...app.sessionShells]) {
              if (rec.boxKey !== task.box_key) continue;
              if (rec.attachedTaskId !== null) continue; // a genuinely pre-pick shell
              if (rec.exitEmitted) continue;
              if (!sessionShellRunning(app, shellId)) continue;
              if (!isSessionOwnedBy(rec.sessionId, task.owner_session)) continue;
              app.broker.handleShellEvent("deleted", { id: shellId });
            }
          }
        }
        if (app.bug === "drop-shell-on-release") {
          // release() forgot these shells: a re-pick never sees them, so the
          // reaper ends the new lease while the child shell is still running.
          for (const task of activeBefore) {
            if (task.shell_id !== null) continue;
            const owned: Array<[string, SessionShellRecord]> = [];
            for (const [shellId, rec] of [...app.sessionShells]) {
              if (rec.boxKey !== task.box_key) continue;
              if (rec.attachedTaskId === task.id) continue; // this lease owns it
              if (rec.exitEmitted) continue;
              if (!sessionShellRunning(app, shellId)) continue;
              if (!isSessionOwnedBy(rec.sessionId, task.owner_session)) continue;
              if (rec.attachedTaskId !== null) {
                const prior = db.getTask(rec.attachedTaskId);
                if (taskIsActive(prior)) continue; // another live lease owns it
              }
              owned.push([shellId, rec]);
            }
            if (!owned.some(([, rec]) => rec.sessionId !== task.owner_session)) continue;
            for (const [shellId, rec] of owned) {
              app.forgottenReleaseShells.add(shellId);
              if (rec.attachedTaskId === null) rec.attachedTaskId = "__detached__";
              app.broker.handleShellEvent("deleted", { id: shellId });
            }
          }
        }
        if (app.bug === "hold-after-adopted-shell-exits") {
          // Simulates a broker that keeps a re-picked manual lease alive past grace
          // even after its adopted shell has already exited and been observed.
          for (const task of activeBefore) {
            if (task.shell_id !== null) continue;
            if (nowMs - lastActivityOf(task) < graceMsOf(task)) continue;
            if ((evidenceBefore.get(task.id) ?? []).length > 0) continue;
            if (owesReaperPass(app, task)) continue;
            if (task.has_run_shell === 1) {
              db.recordActivity(task.id, nowMs);
            }
          }
        }

        if (app.bug === "hold-offline-forever") {
          // Keeps a lease on a box that went stale/offline past the freshness
          // window and past grace: release-after-grace must catch the leak.
          for (const task of activeBefore) {
            if (task.shell_id !== null) continue;
            if (boxIsOnline(app, task.box_id)) continue;
            if (nowMs - lastActivityOf(task) < graceMsOf(task)) continue;
            if ((evidenceBefore.get(task.id) ?? []).length > 0) continue;
            db.recordActivity(task.id, nowMs);
          }
        }

        // Planted bug: the reaper trusts the API's "running" forever and never
        // cross-checks whether the remote process actually still exists.
        const phantomRestore: SimShell[] = [];
        if (app.bug === "phantom-running-shell") {
          for (const c of phantomCandidates) {
            if (c.shell.phantom) {
              c.shell.phantom = false;
              phantomRestore.push(c.shell);
            }
          }
        }

        // Planted bug: a shell event for a session refreshes ALL of that
        // session's leases, including an idle one on another box.
        if (app.bug === "cross-box-shell-renews") {
          const shellBoxes = new Map<string, Set<string>>();
          for (const shell of app.shells.values()) {
            if (shell.status !== "running" || shell.phantom || !shell.sessionId) continue;
            if (!sessionShellRunning(app, shell.id)) continue;
            let boxes = shellBoxes.get(shell.sessionId);
            if (!boxes) {
              boxes = new Set<string>();
              shellBoxes.set(shell.sessionId, boxes);
            }
            boxes.add(shell.boxKey);
          }
          for (const task of graceCandidates) {
            if (!task.owner_session) continue;
            const boxes = shellBoxes.get(task.owner_session);
            if (!boxes || boxes.has(task.box_key)) continue;
            db.recordActivity(task.id, nowMs);
          }
        }

        app.reapsInFlight += 1;
        const soloReap = app.reapsInFlight === 1;
        let counts: { released: number; expired: number; hung: number; cleaned: number; phantom?: number };
        try {
          counts = await app.broker.reapTasks();
        } finally {
          for (const h of hidden) h.shell.status = h.status;
          for (const shell of phantomRestore) shell.phantom = true;
          app.reapsInFlight -= 1;
        }
        // Sync model shell-ownership bookkeeping with the broker pass that just ran:
        // - shells on now-terminal tasks return to unattached (null) unless forgotten;
        // - silently exited shells discovered during this pass no longer owe a reaper pass;
        // - live unattached shells adopted by an active manual lease record the new task id.
        for (const rec of app.sessionShells.values()) {
          if (rec.attachedTaskId !== null && rec.attachedTaskId !== "__detached__" && !app.forgottenReleaseShells.has(rec.shellId)) {
            const owner = db.getTask(rec.attachedTaskId);
            if (!owner || !taskIsActive(owner)) {
              rec.attachedTaskId = null;
            } else if (!rec.exitEmitted && !sessionShellRunning(app, rec.shellId)) {
              rec.exitEmitted = true;
            }
          }
        }
        for (const active of db.listTasks({ activeOnly: true })) {
          if (active.shell_id !== null) continue;
          for (const rec of app.sessionShells.values()) {
            if (rec.attachedTaskId !== null) continue;
            if (app.forgottenReleaseShells.has(rec.shellId)) continue;
            if (rec.boxKey !== active.box_key) continue;
            if (!isSessionOwnedBy(rec.sessionId, active.owner_session)) continue;
            if (!sessionShellRunning(app, rec.shellId)) {
              rec.exitEmitted = true;
              continue;
            }
            rec.attachedTaskId = active.id;
          }
        }

        // A concurrent round's pass decides for itself; judging an in-flight one
        // would see work it has not finished yet.
        const canJudge = soloReap && app.reapsInFlight === 0;

        // ---- Invariants over the pass just run -------------------------------
        if (canJudge) for (const task of activeBefore) {
          const after = db.getTask(task.id);
          if (taskIsActive(after)) continue;
          const evidence = evidenceBefore.get(task.id) ?? [];
          if (evidence.length > 0) {
            app.releaseWhileAliveViolations.push(
              `Reap ended ${task.id} on ${task.box_key} while ${evidence.join(", ")}`,
            );
          }
          // A manual pick's between-commands grace is sacred.
          if (task.shell_id === null && nowMs - lastActivityOf(task) < graceMsOf(task)) {
            app.loseBetweenCommandsViolations.push(
              `Reap ended manual claim ${task.id} on ${task.box_key} after ${nowMs - lastActivityOf(task)}ms < ${graceMsOf(task)}ms grace`,
            );
          }
        }
        if (canJudge) for (const task of graceCandidates) {
          if (!taskIsActive(db.getTask(task.id))) continue;
          // Work that appeared while the pass ran (a concurrent shell or live
          // process) is a reason to keep the lease, not a leak.
          if (liveEvidence(app, task).length > 0) continue;
          app.releaseAfterGraceViolations.push(
            `Reap kept idle manual claim ${task.id} on ${task.box_key} past ${graceMsOf(task)}ms grace with no live work`,
          );
        }
        if (canJudge) for (const c of childHoldCandidates) {
          if (!taskIsActive(db.getTask(c.task.id))) {
            app.childSessionHoldViolations.push(
              `child session shell ${c.shell.shellId} (${c.shell.sessionId}) did not keep ${c.task.id}'s lease on ${c.task.box_key}`,
            );
          }
        }
        // A phantom shell past the phantom grace, with no other live work and
        // past its own lease grace, must not have kept its lease alive.
        if (canJudge) for (const c of phantomCandidates) {
          const after = db.getTask(c.task.id);
          if (!after || !taskIsActive(after)) {
            app.evictedPhantomShells.add(c.shell.id);
            continue;
          }
          // Work that appeared while the pass ran keeps the lease legitimately.
          if (liveEvidence(app, c.task).length > 0) continue;
          const renewed = after.heartbeat_at_ms === nowMs;
          if (c.manual) {
            // A phantom manual shell may be evicted ONCE (recording exit and starting its
            // single grace window); if renewed again with counts.phantom === 0 or already
            // evicted earlier, it is leaking the lease.
            if ((counts.phantom ?? 0) > 0 && !app.evictedPhantomShells.has(c.shell.id)) {
              app.evictedPhantomShells.add(c.shell.id);
              continue;
            }
            // Inside the between-commands grace a manual lease is still sacred;
            // a bound run shell is scoped to its shell and must end at once.
            if (nowMs - lastActivityOf(c.task) < graceMsOf(c.task)) continue;
            if (!renewed && app.evictedPhantomShells.has(c.shell.id)) continue;
            app.phantomShellViolations.push(
              `phantom shell ${c.shell.id} (${nowMs - c.shell.lastOutputAtMs}ms silent) kept manual claim ${c.task.id} on ${c.task.box_key}${renewed ? " and renewed it" : ""}`,
            );
          } else if (c.task.shell_id === c.shell.id) {
            app.phantomShellViolations.push(
              `phantom shell ${c.shell.id} (${nowMs - c.shell.lastOutputAtMs}ms silent) kept bound task ${c.task.id} on ${c.task.box_key}`,
            );
          }
        }

        // Planted bug: a reaper that expires a live-but-hung shell.
        if (app.bug === "expire-hung-shell") {
          for (const c of hungCandidates) {
            db.expireTask(c.task.id, nowMs, "hung shell expired by buggy reaper");
          }
        }

        for (const c of hungCandidates) {
          const after = db.getTask(c.task.id);
          if (!after || (after.status !== "claimed" && after.status !== "running")) {
            app.hungShellViolations.push(`hung shell ${c.shell.id} task ${c.task.id} was expired/released by Reap`);
          } else if (after.repos.some((r) => r.active_lock !== 1)) {
            app.hungShellViolations.push(`hung shell ${c.shell.id} task ${c.task.id} lost its repo lock`);
          }
        }
        for (const task of liveManual) {
          const after = db.getTask(task.id);
          if (!after || (after.status !== "claimed" && after.status !== "running")) {
            app.liveManualClaimViolations.push(`live manual claim ${task.id} on ${task.box_key} was expired by Reap`);
          }
        }
        for (const [shellId, rec] of app.finishedShells) {
          const shell = app.shells.get(shellId);
          if (!shell || (shell.status !== "exited" && shell.status !== "failed")) continue;
          const task = db.getTask(rec.taskId);
          // Only the shell the task still points at describes its process: a
          // task deliberately rebound to another live shell is not "exited".
          if (task && task.shell_id === shellId && (task.status === "claimed" || task.status === "running")) {
            app.runExitViolations.push(`finished shell ${shellId} task ${task.id} still active after Reap`);
          }
        }

        for (const [ck, tid] of [...app.activeClaimKeys]) {
          const t = db.getTask(tid);
          if (!t || (t.status !== "claimed" && t.status !== "running")) {
            if (t?.claim_key) app.finishedClaimKeys.set(t.claim_key, { taskId: t.id, boxKey: t.box_key });
            app.activeClaimKeys.delete(ck);
          }
        }
        await drainMicrotasks();
        // Rule 6: every task the pass ended cleanly proves it flagged the box
        // and swept the task's process tree and containers.
        for (const task of activeBefore) {
          const after = db.getTask(task.id);
          if (!after || taskIsActive(after)) continue;
          if (after.status !== "done" && after.status !== "failed") continue;
          checkCleanSettled(app, after, "reap");
        }
        return { ok: true, note: `released=${counts.released} expired=${counts.expired} hung=${counts.hung}` };
      }
      case "SetBoxState": {
        app.broker.setState(action.box, action.state);
        return { ok: true };
      }
      case "SetLoad": {
        const b = app.world.get(action.box);
        if (b) b.load1 = action.load1;
        return { ok: true };
      }
      case "SetLegacyBusy": {
        const b = app.world.get(action.box);
        if (b) b.legacyBusy = action.busy;
        return { ok: true };
      }
      case "SetDiskLow": {
        const b = app.world.get(action.box);
        if (b) b.diskFree = Math.round(action.freeGib * GIB);
        return { ok: true };
      }
      case "SetMemLow": {
        const b = app.world.get(action.box);
        if (b) b.memAvail = Math.round(action.availGib * GIB);
        return { ok: true };
      }
      case "ToggleOnline": {
        const b = app.world.get(action.box);
        if (b && b.key !== "local") b.online = !b.online;
        return { ok: true };
      }
      case "SpawnWorktree": {
        const b = app.world.get(action.box);
        if (b) {
          const r = REPOS[action.repoIdx];
          const suffix = action.taskIdSuffix ?? `tsk_${(app.nextRpcId + 1000).toString(16)}`;
          const wtPath = `${b.homeDir}/projects/zz_worktrees/${r.slug.replace("/", "__")}--${suffix}`;
          const size = 2 * GIB;
          b.checkouts.set(wtPath, {
            path: wtPath,
            commonGitDir: `${b.homeDir}/projects/${r.slug.split("/")[1]}/.git`,
            repoSlug: r.slug,
            remoteUrl: r.url,
            branch: BRANCHES[action.shaIdx % BRANCHES.length],
            headSha: COMMITS[action.shaIdx],
            dirty: action.dirty,
            isWorktree: true,
            hasGitFile: !action.orphan,
            inUseByProcess: action.inUse,
            headInCommonRefs: !action.unpushed,
            mtimeMs: app.nowMs,
            sizeBytes: size,
          });
          b.diskFree = Math.max(1 * GIB, b.diskFree - size);
        }
        return { ok: true };
      }
      case "AdvanceClock": {
        const detachedBefore = app.broker.listWaitQueue().filter((entry) => entry.state === "detached").length;
        app.nowMs += action.ms;
        // Only Reap may expire a claim: expiring here, without looking for a
        // live process, is exactly the worker-8 clobber the reaper prevents.
        app.broker.db.pruneTelemetry(app.nowMs);
        if (detachedBefore > 0) {
          const detachedAfter = app.broker.listWaitQueue().filter((entry) => entry.state === "detached").length;
          if (detachedAfter < detachedBefore) {
            app.broker.drainWaitQueue();
            await drainMicrotasks();
          }
        }
        return { ok: true, note: `now=${app.nowMs}` };
      }
      case "CheckPollerHealth": {
        app.pollerHealthChecks += 1;
        for (const violation of await probePollerHealth(app)) {
          if (!app.pollerHealthViolations.includes(violation)) app.pollerHealthViolations.push(violation);
        }
        for (const violation of await probeStuckProbeEviction(app)) {
          if (!app.stuckProbeViolations.includes(violation)) app.stuckProbeViolations.push(violation);
        }
        for (const violation of await probeSharedBrokerDispose(app)) {
          if (!app.pollerHealthViolations.includes(violation)) app.pollerHealthViolations.push(violation);
        }
        return {
          ok: app.pollerHealthViolations.length === 0 && app.stuckProbeViolations.length === 0,
          note: `checks=${app.pollerHealthChecks}`,
        };
      }
      case "CheckPerSizeQueueFairness": {
        if (!app.perSizeFairnessProbeDone) {
          app.perSizeFairnessProbeDone = true;
          for (const violation of await probePerSizeQueueFairness(app)) {
            if (!app.perSizeQueueViolations.includes(violation)) app.perSizeQueueViolations.push(violation);
          }
        }
        return {
          ok: app.perSizeQueueViolations.length === 0,
          note: `per-size-fairness=${app.perSizeFairnessProbeDone}`,
        };
      }
      case "CrashRestart": {
        app.preCrashTasks = app.broker.db
          .listTasks({ activeOnly: true })
          .map((t) => ({ id: t.id, box_id: t.box_id, status: t.status }));
        // Drop all in-flight RPCs as connection-lost, kill broker, re-open same SQLite WAL DB!
        for (const rpc of app.pending.values()) {
          rpc.reject(new Error("broker crashed"));
        }
        app.pending.clear();
        app.broker.stop();
        // broker.stop() settles every in-memory caller cleanly and detaches
        // its durable ticket; per-size fair-grant epochs persist in SQLite.
        app.queuedWaiters.clear();
        app.crossSizeArmed = null;
        app.broker.db.close();
        await drainMicrotasks();
        // A fresh broker starts with an empty in-memory shell tracker: session
        // shells are only rediscovered when the host emits a new created event.
        // Bound `boxes.run` shells survive through their persisted shell_id.
        app.sessionShells.clear();
        app.lastShellStartTaskId = null;
        const transport = createChaosTransport(app);
        app.broker = createBroker({
          dbPath: app.dbPath,
          transport,
          poll: false,
          now: () => app.nowMs,
          nextId: (prefix) => prefix + "_" + String(app.nextIdSeq++).padStart(6, "0"),
          scanRoots: ["~/projects"],
          reservedFreeBoxes: 1,
        });
        instrumentBroker(app);
        app.crashes += 1;
        return { ok: true, note: `restored=${app.preCrashTasks.length}` };
      }
      case "RegisterSsh": {
        if (!app.world.has(action.key)) {
          app.world.set(action.key, {
            key: action.key,
            os: "Linux",
            arch: "x86_64",
            homeDir: "/home/exedev",
            cores: 4,
            ramTotal: 15 * GIB,
            memAvail: 14 * GIB,
            diskTotal: 50 * GIB,
            diskFree: 40 * GIB,
            load1: 0.02,
            cpuTicksActive: 100,
            cpuTicksTotal: 10000,
            pressure: 1,
            psiSome: 0,
            psiFull: 0,
            online: true,
            transport: "ssh",
            bootId: `boot-${action.key}`,
            machineUid: `uid-${action.key}`,
            checkouts: new Map(),
            cacheBytes: 1 * GIB,
            legacyBusy: false,
          });
          app.sshExtras.push(action.key);
        }
        app.broker.register({
          key: action.key,
          transport: "ssh",
          address: `exedev@${action.key}.example.ts.net`,
          tags: ["lane"],
        });
        return { ok: true };
      }
      case "RemoveSsh": {
        const hadActive = app.broker.db.listTasks({ boxKey: action.key, activeOnly: true }).length > 0;
        const removed = app.broker.remove(action.key);
        if (hadActive) {
          expect(removed, "refuse-remove-box-with-active-tasks").toEqual(false);
        }
        if (removed) {
          app.world.delete(action.key);
          app.seenMeta.delete(action.key);
          app.sshExtras = app.sshExtras.filter((k) => k !== action.key);
        }
        return { ok: removed };
      }
    }
}

export default test<FleetAction, ModelState, { fleet: typeof fleetHost }>({
  id: "fleet-chaos-scheduler",
  description: "adversarial async reordering, subagent session shells, grace-window leases, GC-vs-TierB races & SQLite crash recovery",
  maxSteps: 60,
  bug: "pick-allows-master",
  hosts: { fleet: fleetHost },
  state: () => ({ totalPicks: 0, totalReleases: 0, totalCleans: 0, totalCrashes: 0 }),

  choices(w): Choice<FleetAction>[] {
    const app = w.apps.fleet;
    const out: Choice<FleetAction>[] = [];
    const pendingIds = [...app.pending.keys()];
    // A Tier A RPC parked past the stall window: the next refresh must evict it.
    const parkedTierA = [...app.pending.values()].some(
      (rpc) => rpc.kind === "tierA" && app.nowMs - rpc.startedAtMs >= POLL_STALL_AFTER_MS,
    );
    const activeTasks = app.broker.db.listTasks({ activeOnly: true });
    const allBoxKeys = [...app.world.keys()];
    const workerKeys = allBoxKeys.filter((k) => k !== "local");
    const runningShells = [...app.shells.values()].filter((s) => s.status === "running");
    const manualTasks = activeTasks.filter((t) => !t.shell_id);
    // Choices that move toward run/reap coverage: a stale fleet has no
    // admissible box, so refreshing must win until a worker is fresh again.
    const db = app.broker.db;
    const freshWorkers = workerKeys.filter((key) => {
      const box = db.getBox(key);
      return Boolean(
        box &&
        box.state === "active" &&
        box.last_seen_ms != null &&
        app.nowMs - box.last_seen_ms <= STALE_AFTER_MS,
      );
    });
    const fleetStale = freshWorkers.length === 0;
    const silentShell = runningShells.some((s) => app.nowMs - s.lastOutputAtMs >= HUNG_AFTER_MS);
    const finishedShell = app.finishedShells.size > 0;
    const runningSessionShells = [...app.sessionShells.values()].filter((rec) =>
      sessionShellRunning(app, rec.shellId),
    );
    const manualPastGrace = manualTasks.some((t) => app.nowMs - lastActivityOf(t) >= graceMsOf(t));
    const offlineGraceTask = manualTasks.some(
      (t) => !boxIsOnline(app, t.box_id) && app.nowMs - lastActivityOf(t) >= graceMsOf(t),
    );
    // A manual lease that live work (or a descendant shell) is holding: push the
    // schedule to the grace boundary and the reaper that must respect it.
    const liveShellHeld = manualTasks.some(
      (t) => liveEvidence(app, t).length > 0 || descendantSessionShell(app, t) !== null,
    );
    // A released-but-forgotten child shell that the same session re-picked:
    // the grace boundary and a reaper pass are the whole point of the model.
    const holdsForgottenShell = (t: { box_key: string; owner_session: string | null }): boolean =>
      app.bug === "drop-shell-on-release" &&
      Boolean(t.owner_session) &&
      [...app.forgottenReleaseShells].some((shellId) => {
        const rec = app.sessionShells.get(shellId);
        return Boolean(
          rec &&
          !rec.exitEmitted &&
          rec.boxKey === t.box_key &&
          sessionShellRunning(app, shellId) &&
          isSessionOwnedBy(rec.sessionId, t.owner_session),
        );
      });
    const forgottenHeld = manualTasks.some((t) => holdsForgottenShell(t));
    const linuxWorkers = allBoxKeys.filter((k) => k !== "local" && app.world.get(k)?.os === "Linux");
    // An idle Linux manual lease whose only "liveness" is a leaked Docker
    // label proxy: the proxy-keeps-idle-alive bug renews it forever.
    const proxyIdleTasks = manualTasks.filter(
      (t) =>
        !t.shell_id &&
        app.world.get(t.box_key)?.os === "Linux" &&
        (app.simProxies.get(t.box_key)?.has(t.id) ?? false) &&
        liveEvidence(app, t).length === 0 &&
        app.nowMs - lastActivityOf(t) >= graceMsOf(t),
    );
    const proxyIdle = proxyIdleTasks.length > 0;
    // The broker only probes a lease's cgroup once the box is still online:
    // reaping a stale box would expire it for the wrong reason.
    const proxyIdleFresh =
      proxyIdle &&
      proxyIdleTasks.every((t) => {
        const b = db.getBox(t.box_key);
        return Boolean(b && b.last_seen_ms != null && app.nowMs - b.last_seen_ms <= STALE_AFTER_MS);
      });
    const proxyAttached = manualTasks.some(
      (t) =>
        !t.shell_id &&
        app.world.get(t.box_key)?.os === "Linux" &&
        (app.simProxies.get(t.box_key)?.has(t.id) ?? false) &&
        liveEvidence(app, t).length === 0,
    );
    const shellBug = app.bug === "proxy-keeps-idle-alive" || app.bug === "cross-box-shell-renews";
    // A manual lease that already has a live attached shell has evidence; the
    // proxy-keeps-idle-alive path needs exactly one shell, then its exit.
    const hasAttachedRunning = (t: { id: string }): boolean =>
      [...app.sessionShells.values()].some(
        (rec) => rec.attachedTaskId === t.id && !rec.exitEmitted && sessionShellRunning(app, rec.shellId),
      );
    // A session holding manual leases on two boxes: a shell on one must never
    // renew the idle one (cross-box-shell-renews).
    const crossBoxSessions = new Set<string>();
    for (const t of manualTasks) {
      if (!t.owner_session) continue;
      if (manualTasks.some((o) => o.id !== t.id && o.owner_session === t.owner_session && o.box_key !== t.box_key)) {
        crossBoxSessions.add(t.owner_session);
      }
    }

    // 1. Out-of-order RPC resolution & fault injection (the chaos scheduler!)
    for (const id of pendingIds.slice(0, 6)) {
      const rpc = app.pending.get(id)!;
      out.push(choice<FleetAction>({ op: "ResolveRpc", rpcId: id }, rpc.kind === "listPaired" ? 5 : 4));
      if (rpc.kind === "tierA" || rpc.kind === "tierB") {
        out.push(choice<FleetAction>({ op: "FailRpc", rpcId: id, mode: "empty" }, 1));
        out.push(choice<FleetAction>({ op: "FailRpc", rpcId: id, mode: "timeout" }, 1));
      } else if (rpc.kind === "gcList" || rpc.kind === "gcRemove") {
        out.push(choice<FleetAction>({ op: "FailRpc", rpcId: id, mode: "error" }, 1));
      }
    }
    if (pendingIds.length >= 1) {
      out.push(choice<FleetAction>({ op: "ResolveAllRpcs" }, fleetStale ? (shellBug ? 30 : 16) : 5));
    }

    // 2. Start probes / scans / GC (even while others are already in flight!)
    if (pendingIds.length < 14) {
      const refreshWeight = (fleetStale ? (shellBug ? 40 : 16) : 3) + (parkedTierA ? 40 : 0);
      out.push(choice<FleetAction>({ op: "StartRefresh", repos: false }, refreshWeight));
      out.push(choice<FleetAction>({ op: "StartRefresh", repos: true }, refreshWeight));
      out.push(choice<FleetAction>({ op: "StartRepoScan", box: workerKeys[w.step % workerKeys.length] }, 2));
      out.push(choice<FleetAction>(
        { op: "StartClean", dryRun: false, force: false, lowDisk: false },
        app.bug === "unlabelled-container-survives" ? 14 : 2,
      ));
      out.push(choice<FleetAction>({ op: "StartClean", box: "worker-1", dryRun: false, force: false, lowDisk: true }, 2));
      out.push(choice<FleetAction>({ op: "StartClean", box: "worker-2", dryRun: false, force: true, lowDisk: false }, 1));
      out.push(choice<FleetAction>({ op: "StartClean", box: "local", dryRun: false, force: true, lowDisk: true }, 1));
      out.push(choice<FleetAction>({ op: "StartClean", box: "mac", dryRun: true, force: false, lowDisk: false }, 1));
    }

    // 3. Picks: single-repo, multi-repo, full-box 4-core jitter, pinned master, burst herd, idempotent claim_key
    const ses = SESSIONS[w.step % SESSIONS.length];
    const pickWeight = shellBug ? 10 : app.bug === "hunt-takes-reserved-box" ? 9 : 4;
    const sizeBug =
      app.bug === "large-picks-small-box" ||
      app.bug === "small-steals-large-from-waiter" ||
      app.bug === "cross-size-queue-unfair";
    const largeWeight = sizeBug ? 24 : 2;
    out.push(choice<FleetAction>({
      op: "Pick", session: ses, repoIdxs: [0], commitIdxs: [0], mode: "exclusive", estCores: 4, estRamMb: 2048, newClaimKey: true,
    }, pickWeight));
    // Box sizes: explicit large, implicit large from cores, implicit large from
    // RAM, and an explicit small request. A large request must never land on a
    // small box; a small request must prefer free small boxes.
    out.push(choice<FleetAction>({
      op: "Pick", session: ses, repoIdxs: [0], commitIdxs: [0], mode: "exclusive", estCores: 6, estRamMb: 2048, size: "large", newClaimKey: true,
    }, largeWeight));
    out.push(choice<FleetAction>({
      op: "Pick", session: ses, repoIdxs: [0], commitIdxs: [0], mode: "exclusive", estCores: 6, estRamMb: 2048,
    }, largeWeight));
    out.push(choice<FleetAction>({
      op: "Pick", session: ses, repoIdxs: [0, 1], commitIdxs: [0, 1], mode: "exclusive", estCores: 2, estRamMb: 8192,
    }, largeWeight));
    out.push(choice<FleetAction>({
      op: "Pick", session: ses, repoIdxs: [0], commitIdxs: [0], mode: "exclusive", estCores: 2, estRamMb: 1024, size: "small",
    }, pickWeight));
    out.push(choice<FleetAction>({
      op: "Pick", session: ses, repoIdxs: [0, 1], commitIdxs: [0, 1], mode: "exclusive", estCores: 1, estRamMb: 1024,
    }, pickWeight));
    out.push(choice<FleetAction>({
      op: "Pick", session: ses, repoIdxs: [0, 2], commitIdxs: [0, 2], mode: "readonly", estCores: 0.25, estRamMb: 512,
    }, 3));
    out.push(choice<FleetAction>({
      op: "Pick", session: ses, repoIdxs: [0], commitIdxs: [0], mode: "exclusive", estCores: 1, estRamMb: 512, pinBox: "local",
    }, 2));
    out.push(choice<FleetAction>({
      op: "BurstPick", count: 3, repoIdx: w.step % 2, mode: "exclusive",
    }, app.bug === "hunt-takes-reserved-box" ? 10 : 2));

    // 3b. Long work and reserved capacity: a long hunt/campaign may never take
    // the last free worker that short work is guaranteed; short picks still may.
    const longWeight = app.bug === "hunt-takes-reserved-box" ? 30 : 4;
    out.push(choice<FleetAction>({ op: "PickLong", session: ses, kind: "hunt" }, longWeight));
    out.push(choice<FleetAction>({ op: "PickLong", session: ses, kind: "campaign", estDurationMin: 90 }, longWeight));
    // Long large work: the per-size reserve is enforced on the box size it
    // really takes, explicitly or inferred from a large estimate.
    out.push(choice<FleetAction>({ op: "PickLong", session: ses, kind: "long", size: "large" }, largeWeight));
    out.push(choice<FleetAction>({ op: "PickLong", session: ses, kind: "campaign", estCores: 6, estRamMb: 8192 }, largeWeight));
    if (freeWorkerCount(app) <= 1) {
      out.push(choice<FleetAction>({
        op: "PickLong",
        session: ses,
        kind: "hunt",
        pinBox: workerKeys[w.step % workerKeys.length],
      }, app.bug === "hunt-takes-reserved-box" ? 30 : 2));
    }

    // 3c. The fair FIFO wait queue: queue behind a full fleet, then let a
    // release or a drain grant the waiters in fair rotation.
    const unresolvedQueue = [...app.queuedWaiters.values()].filter((waiter) => waiter.resolved === undefined);
    const unfairQueue = app.bug === "queue-unfair-fifo";
    const queueShortSession = unfairQueue ? SESSIONS[0] : ses;
    out.push(choice<FleetAction>({
      op: "QueuePick", session: queueShortSession, isLong: false, waitMs: 600_000,
    }, unfairQueue ? 18 : 3));
    out.push(choice<FleetAction>({
      op: "QueuePick", session: ses, isLong: true, waitMs: 600_000,
    }, unfairQueue ? 6 : 2));
    // Waiting requests of both sizes: a freed large box goes to waiting large
    // work first, and fairness is tracked separately per size.
    out.push(choice<FleetAction>({
      op: "QueuePick", session: ses, isLong: true, waitMs: 600_000, size: "large",
    }, sizeBug ? 18 : 2));
    out.push(choice<FleetAction>({
      op: "QueuePick", session: ses, isLong: false, waitMs: 600_000, size: "large",
    }, sizeBug ? 14 : 1));
    out.push(choice<FleetAction>({
      op: "QueuePick", session: ses, isLong: false, waitMs: 600_000, size: "small",
    }, sizeBug ? 10 : 1));
    // Implicit large: a queue request classified by its cores or RAM estimate.
    out.push(choice<FleetAction>({
      op: "QueuePick", session: ses, isLong: false, waitMs: 600_000, estCores: 6,
    }, sizeBug ? 14 : 1));
    out.push(choice<FleetAction>({
      op: "QueuePick", session: ses, isLong: true, waitMs: 600_000, estRamMb: 8192,
    }, sizeBug ? 14 : 1));
    // Pinned hardware mismatch: a queued request that outgrows its pinned
    // box's size or cores/RAM must fail fast, never wait.
    const pinnedMismatchBug = app.bug === "pinned-mismatch-queues";
    if (db.getBox("worker-1")?.cores != null) {
      out.push(choice<FleetAction>({
        op: "QueuePick", session: ses, isLong: false, waitMs: 600_000,
        pinBox: "worker-1", size: "large", estCores: 8, estRamMb: 12000,
      }, pinnedMismatchBug ? 40 : 3));
    }
    if (db.getBox("worker-3")?.cores != null) {
      out.push(choice<FleetAction>({
        op: "QueuePick", session: ses, isLong: false, waitMs: 600_000,
        pinBox: "worker-3", estCores: 16, estRamMb: 2048,
      }, pinnedMismatchBug ? 30 : 2));
    }
    out.push(choice<FleetAction>(
      { op: "DrainQueue" },
      unresolvedQueue.length > 0 ? (unfairQueue ? 10 : 4) : 1,
    ));
    // #240: a queued pick's caller goes away (job cancelled, withdrawn, session
    // ended), and a large waiter must never hold back small work.
    const abortBug = app.bug === "abort-keeps-waiter";
    const holBug = app.bug === "drain-head-of-line";
    for (const waiter of unresolvedQueue.slice(0, 3)) {
      for (const how of ["abort", "cancel_wait", "session_end"] as const) {
        out.push(choice<FleetAction>({ op: "EndQueuedCaller", seq: waiter.seq, how }, abortBug ? 12 : 1));
      }
    }
    if (abortBug) {
      out.push(choice<FleetAction>({ op: "QueuePick", session: ses, isLong: false, waitMs: 600_000, size: "large" }, 20));
    }
    if (holBug) {
      out.push(choice<FleetAction>({ op: "QueuePick", session: ses, isLong: false, waitMs: 600_000, size: "large" }, 30));
      out.push(choice<FleetAction>({ op: "QueuePick", session: ses, isLong: false, waitMs: 600_000, size: "small" }, 20));
    }
    if (unfairQueue) {
      // Enqueue A1, A2, B1 on a full fleet, then free exactly one box: the fair
      // broker grants A1, and a buggy one serves A2 ahead of B1.
      const shortWaiters = unresolvedQueue.filter((waiter) => !waiter.isLong && waiter.size === "small");
      const alphaShort = shortWaiters.filter((waiter) => waiter.session === SESSIONS[0]);
      const betaShort = shortWaiters.filter((waiter) => waiter.session === SESSIONS[1]);
      if (shortWaiters.length === 0) {
        out.push(choice<FleetAction>({ op: "BurstPick", count: 4, repoIdx: 0, mode: "exclusive" }, 30));
        out.push(choice<FleetAction>({ op: "QueuePick", session: SESSIONS[0], isLong: false, waitMs: 600_000 }, 40));
      } else if (alphaShort.length < 2 || betaShort.length < 1) {
        const nextSession = alphaShort.length < 2 ? SESSIONS[0] : SESSIONS[1];
        out.push(choice<FleetAction>({ op: "QueuePick", session: nextSession, isLong: false, waitMs: 600_000 }, 50));
      } else {
        const victim = activeTasks.find((task) => task.mode === "exclusive");
        if (victim) {
          out.push(choice<FleetAction>({ op: "Release", taskId: victim.id, status: "done" }, 70));
        }
      }
    }

    // Box size of a claimed task's box, straight from probed hardware.
    const boxSizeOfKey = (key: string): BoxSize | null => {
      const row = db.getBox(key);
      if (!row) return null;
      const latest = db.getLatestSample(row.id);
      return classifyBoxSize(row.cores, latest?.mem_total ?? row.ram_bytes);
    };
    const exclusiveCountOfSize = (size: BoxSize): number =>
      activeTasks.filter((task) => task.mode === "exclusive" && boxSizeOfKey(task.box_key) === size).length;

    if (app.bug === "small-steals-large-from-waiter") {
      // Fill both small boxes, then hold exactly one large box so a long large
      // request waits in the queue behind the per-size reserve while a large
      // box is still free. A small pick must not take that box.
      const freeNow = countFreeWorkersBySize(db.listCandidates(), {}, app.nowMs);
      const largeWaiters = [...app.queuedWaiters.values()].filter(
        (waiter) =>
          waiter.resolved === undefined &&
          app.nowMs < waiter.deadlineMs &&
          resolveRequestSize(waiter.request) === "large",
      );
      if (exclusiveCountOfSize("small") < 2) {
        out.push(choice<FleetAction>({
          op: "Pick", session: ses, repoIdxs: [0], commitIdxs: [0], mode: "exclusive", estCores: 1, estRamMb: 512, size: "small", newClaimKey: true,
        }, 45));
      } else if (exclusiveCountOfSize("large") < 1) {
        out.push(choice<FleetAction>({
          op: "Pick", session: ses, repoIdxs: [0], commitIdxs: [0], mode: "exclusive", estCores: 6, estRamMb: 2048, size: "large", newClaimKey: true,
        }, 45));
      } else if (largeWaiters.length === 0) {
        // The per-size reserve blocks this long large request while exactly one
        // large box is free, so it really waits in the fair queue.
        out.push(choice<FleetAction>({
          op: "QueuePick", session: ses, isLong: true, waitMs: 600_000, size: "large",
        }, 70));
      } else if (freeNow.large > 0) {
        out.push(choice<FleetAction>({
          op: "Pick", session: ses, repoIdxs: [0], commitIdxs: [0], mode: "exclusive", estCores: 1, estRamMb: 512, size: "small", newClaimKey: true,
        }, 80));
      } else {
        const victim = activeTasks.find((task) => task.mode === "exclusive" && boxSizeOfKey(task.box_key) === "large");
        if (victim) out.push(choice<FleetAction>({ op: "Release", taskId: victim.id, status: "done" }, 40));
      }
    }

    if (app.bug === "cross-size-queue-unfair") {
      // Fill the fleet, queue A's large request before B's, then queue A's
      // small request. Freeing a small box grants A's small request; a shared
      // global epoch would then demote A's earlier large waiter behind B's.
      const sizeWaiters = [...app.queuedWaiters.values()].filter(
        (waiter) => waiter.resolved === undefined && app.nowMs < waiter.deadlineMs,
      );
      const aLarge = sizeWaiters
        .filter((waiter) => waiter.session === SESSIONS[0] && resolveRequestSize(waiter.request) === "large")
        .sort((a, b) => a.seq - b.seq)[0];
      const bLarge = sizeWaiters
        .filter(
          (waiter) =>
            waiter.session === SESSIONS[1] &&
            resolveRequestSize(waiter.request) === "large" &&
            (!aLarge || waiter.seq > aLarge.seq),
        )
        .sort((a, b) => a.seq - b.seq)[0];
      const aSmall = sizeWaiters
        .filter((waiter) => waiter.session === SESSIONS[0] && resolveRequestSize(waiter.request) === "small")
        .sort((a, b) => a.seq - b.seq)[0];
      if (exclusiveCountOfSize("small") < 2) {
        out.push(choice<FleetAction>({
          op: "Pick", session: SESSIONS[0], repoIdxs: [0], commitIdxs: [0], mode: "exclusive", estCores: 1, estRamMb: 512, size: "small", newClaimKey: true,
        }, 45));
      } else if (exclusiveCountOfSize("large") < 2) {
        out.push(choice<FleetAction>({
          op: "Pick", session: SESSIONS[1], repoIdxs: [0], commitIdxs: [0], mode: "exclusive", estCores: 6, estRamMb: 2048, size: "large", newClaimKey: true,
        }, 45));
      } else if (!aLarge) {
        out.push(choice<FleetAction>({
          op: "QueuePick", session: SESSIONS[0], isLong: false, waitMs: 600_000, size: "large",
        }, 70));
      } else if (!bLarge) {
        out.push(choice<FleetAction>({
          op: "QueuePick", session: SESSIONS[1], isLong: false, waitMs: 600_000, size: "large",
        }, 70));
      } else if (!aSmall) {
        out.push(choice<FleetAction>({
          op: "QueuePick", session: SESSIONS[0], isLong: false, waitMs: 600_000, size: "small",
        }, 70));
      } else {
        const victim = activeTasks.find(
          (task) => task.mode === "exclusive" && boxSizeOfKey(task.box_key) === "small",
        );
        if (victim) out.push(choice<FleetAction>({ op: "Release", taskId: victim.id, status: "done" }, 50));
      }
    }

    const bugReuseClaimKey = app.bug === "reuse-finished-claim-key";
    for (const ck of [...app.activeClaimKeys.keys()].slice(0, 2)) {
      out.push(choice<FleetAction>({
        op: "Pick", session: ses, repoIdxs: [0], commitIdxs: [0], mode: "exclusive", estCores: 1, estRamMb: 512, reuseClaimKey: ck,
      }, 2));
    }
    // 3d. claim_key reuse across boxes and after a claim finished. A retry may
    // only answer with a live claim on the requested box; a finished or
    // elsewhere key is a fresh claim.
    for (const [ck, rec] of [...app.finishedClaimKeys].slice(0, 2)) {
      out.push(choice<FleetAction>({
        op: "Pick", session: ses, repoIdxs: [0], commitIdxs: [0], mode: "exclusive", estCores: 1, estRamMb: 512, reuseClaimKey: ck,
      }, bugReuseClaimKey ? 40 : 4));
      const other = workerKeys.find((k) => k !== rec.boxKey);
      if (other) {
        out.push(choice<FleetAction>({
          op: "Pick", session: ses, repoIdxs: [0], commitIdxs: [0], mode: "exclusive", estCores: 1, estRamMb: 512,
          reuseClaimKey: ck, pinBox: other,
        }, bugReuseClaimKey ? 40 : 4));
      }
    }
    for (const [ck, tid] of [...app.activeClaimKeys].slice(0, 2)) {
      const held = app.broker.db.getTask(tid);
      if (!held) continue;
      const other = workerKeys.find((k) => k !== held.box_key);
      if (!other) continue;
      out.push(choice<FleetAction>({
        op: "Pick", session: ses, repoIdxs: [0], commitIdxs: [0], mode: "exclusive", estCores: 1, estRamMb: 512,
        reuseClaimKey: ck, pinBox: other,
      }, bugReuseClaimKey ? 30 : 4));
    }

    // Sessions resolve to titles through the fake server exactly once; the
    // owner view and the wait queue must both carry them.
    out.push(choice<FleetAction>({ op: "TitlesSnapshot" }, 3));

    // 4. Task lifecycle: explicit release (there is no heartbeat API any more)
    for (const t of activeTasks.slice(0, 3)) {
      if (holdsForgottenShell(t)) continue;
      // A settled proxy-idle lease must stay idle for the reaper to judge it;
      // an explicit release would delete the proxy and hide the bug.
      const proxySettled =
        app.bug === "proxy-keeps-idle-alive" &&
        (app.simProxies.get(t.box_key)?.has(t.id) ?? false) &&
        !hasAttachedRunning(t);
      out.push(choice<FleetAction>({
        op: "Release",
        taskId: t.id,
        status: "done",
      }, proxySettled
        ? 1
        : app.bug === "clean-release-skips-cleanup" ||
            app.bug === "proxy-survives-release" ||
            app.bug === "unlabelled-container-survives"
          ? 24
          : 3));
      out.push(choice<FleetAction>({ op: "Release", taskId: t.id, status: "failed" }, 1));
    }
    // Explicit release while a shell is still running: it must move to the
    // unattached pool, and a later pick by the same session must adopt it.
    for (const t of manualTasks.slice(0, 3)) {
      if (!t.owner_session) continue;
      if (holdsForgottenShell(t)) continue;
      const holdsLiveShell = [...app.sessionShells.values()].some(
        (rec) =>
          rec.boxKey === t.box_key &&
          !rec.exitEmitted &&
          sessionShellRunning(app, rec.shellId) &&
          isSessionOwnedBy(rec.sessionId, t.owner_session),
      );
      if (!holdsLiveShell) continue;
      out.push(choice<FleetAction>({ op: "Release", taskId: t.id, status: "done" }, app.bug === "drop-shell-on-release" ? 24 : 8));
    }

    // 4b. Re-pick a box where this session still has a live shell (e.g. after
    // an explicit release): the new manual lease must adopt it as live work.
    const rePickSeen = new Set<string>();
    // A child/grandchild shell is the direct proof for a forgotten release;
    // offer its re-pick first (the owner's own shell is covered too).
    const rePickShells =
      app.bug === "ignore-pre-pick-shell"
        ? runningSessionShells.filter((rec) => rec.attachedTaskId === null)
        : app.bug === "drop-shell-on-release"
          ? runningSessionShells.filter(
              (rec) => rec.sessionId !== SESSIONS.find((s) => isSessionOwnedBy(rec.sessionId, s)),
            )
          : runningSessionShells;
    for (const rec of rePickShells.slice(0, 6)) {
      const owner = SESSIONS.find((s) => isSessionOwnedBy(rec.sessionId, s));
      if (!owner) continue;
      // A pinned pick only ranks a box whose telemetry is fresh.
      if (!freshWorkers.includes(rec.boxKey)) continue;
      const key = owner + "@" + rec.boxKey;
      if (rePickSeen.has(key)) continue;
      rePickSeen.add(key);
      if (activeTasks.some((t) => t.box_key === rec.boxKey && t.owner_session === owner)) continue;
      out.push(choice<FleetAction>({
        op: "Pick", session: owner, repoIdxs: [0], commitIdxs: [0], mode: "exclusive", estCores: 1, estRamMb: 512, pinBox: rec.boxKey,
      }, app.bug === "ignore-pre-pick-shell" ? 40 : app.bug === "drop-shell-on-release" ? 20 : 8));
    }

    // 5. Session shells: owner, subagent child/grandchild (on the owner's box!)
    // and unrelated sessions. A child shell must keep the parent lease alive.
    const alphaTask = manualTasks.find((t) => t.owner_session === "ses_alpha");
    const betaTask = manualTasks.find((t) => t.owner_session === "ses_beta");
    const childShellWeight = app.bug === "drop-shell-on-release" ? 20 : 6;
    // A manual Linux lease with an attached shell gets a Docker label proxy;
    // proxy-keeps-idle-alive needs the shell to exit and the lease to idle.
    const ownerShellWeight = app.bug === "proxy-keeps-idle-alive" ? 12 : 3;
    const proxyShellBlocked = (t: { id: string }): boolean =>
      app.bug === "proxy-keeps-idle-alive" && hasAttachedRunning(t);
    if (alphaTask && !proxyShellBlocked(alphaTask)) {
      out.push(choice<FleetAction>({ op: "SessionShellStart", session: "ses_alpha", box: alphaTask.box_key }, ownerShellWeight));
      out.push(choice<FleetAction>({ op: "SessionShellStart", session: "ses_alpha_child", box: alphaTask.box_key }, childShellWeight));
      out.push(choice<FleetAction>({ op: "SessionShellStart", session: "ses_alpha_grandchild", box: alphaTask.box_key }, app.bug === "drop-shell-on-release" ? 12 : 4));
    }
    if (betaTask && !proxyShellBlocked(betaTask)) {
      out.push(choice<FleetAction>({ op: "SessionShellStart", session: "ses_beta_child", box: betaTask.box_key }, app.bug === "drop-shell-on-release" ? 16 : 4));
      if (app.bug === "proxy-keeps-idle-alive") {
        out.push(choice<FleetAction>({ op: "SessionShellStart", session: "ses_beta", box: betaTask.box_key }, ownerShellWeight));
      }
    }
    const shellSession = SHELL_SESSIONS[w.step % SHELL_SESSIONS.length];
    if (app.bug !== "proxy-keeps-idle-alive") {
      out.push(choice<FleetAction>({
        op: "SessionShellStart",
        session: shellSession,
        box: workerKeys[w.step % workerKeys.length],
      }, app.bug === "cross-box-shell-renews" ? 8 : 3));
    }
    for (const rec of runningSessionShells.slice(0, 3)) {
      const attachedHasProxy =
        rec.attachedTaskId !== null && (app.simProxies.get(rec.boxKey)?.has(rec.attachedTaskId) ?? false);
      const exitWeight = app.bug === "proxy-keeps-idle-alive" && attachedHasProxy ? 40 : 3;
      out.push(choice<FleetAction>({ op: "SessionShellExit", shellId: rec.shellId, exitCode: 0 }, exitWeight));
      out.push(choice<FleetAction>({ op: "SessionShellExit", shellId: rec.shellId, exitCode: 1 }, 1));
      out.push(choice<FleetAction>({ op: "SimShellFinishSilent", shellId: rec.shellId, exitCode: 1 }, 2));
    }
    // Legacy event-only shells (never bound to a lease by the host).
    out.push(choice<FleetAction>({ op: "ShellCreated", session: ses, box: workerKeys[w.step % workerKeys.length] }, 2));
    for (const sh of [...app.unboundShells].slice(0, 2)) {
      out.push(choice<FleetAction>({ op: "ShellExited", shellId: sh, exitCode: 0 }, 3));
    }
    for (const sh of [...app.boundShells].slice(0, 2)) {
      out.push(choice<FleetAction>({ op: "ShellExited", shellId: sh, exitCode: 0 }, 2));
    }

    // 5b. Remote runs, simulated shells and deterministic reaping.
    // run() picks a worker and binds a shell; a bare "true" is finished on
    // arrival, so the wait_ms: 200 path exits without a real sleep.
    const runWeight = freshWorkers.length > 0 ? 8 : 2;
    out.push(choice<FleetAction>({ op: "Run", command: "sleep 300", waitMs: 0, session: ses }, runWeight));
    out.push(choice<FleetAction>({ op: "Run", command: "true", waitMs: 200, session: ses }, Math.max(1, runWeight - 2)));
    out.push(choice<FleetAction>(
      { op: "Run", command: "true", waitMs: 200, session: ses, size: "large" },
      sizeBug ? 6 : 1,
    ));
    for (const sh of runningShells.filter((s) => !s.phantom).slice(0, 3)) {
      out.push(choice<FleetAction>({ op: "SimShellOutput", shellId: sh.id, bytes: 8 }, 3));
      out.push(choice<FleetAction>({ op: "SimShellFinish", shellId: sh.id, exitCode: 0 }, 6));
      out.push(choice<FleetAction>({ op: "SimShellFinish", shellId: sh.id, exitCode: 1 }, 1));
      out.push(choice<FleetAction>({ op: "SimShellVanish", shellId: sh.id }, 1));
    }
    // Phantom shells: the remote process is gone but the API still says
    // "running". A reaper that trusts the API keeps the lease forever.
    for (const sh of runningShells
      .filter((s) => !s.phantom && (app.world.get(s.boxKey)?.os ?? "Darwin") === "Linux")
      .slice(0, 3)) {
      out.push(choice<FleetAction>(
        { op: "SimShellPhantomize", shellId: sh.id },
        app.bug === "phantom-running-shell" ? 40 : 1,
      ));
    }
    // Legacy Testcontainers containers carry no opencode.task label, so only a
    // deliberate unlabelled sweep can reclaim them (unlabelled-container-survives).
    for (const key of linuxWorkers.slice(0, 3)) {
      out.push(choice<FleetAction>(
        { op: "SimSpawnUnlabelledContainer", box: key },
        app.bug === "unlabelled-container-survives" ? 30 : 1,
      ));
    }
    if (linuxWorkers.length > 0) {
      out.push(choice<FleetAction>(
        { op: "SimSpawnUnlabelledContainer", box: linuxWorkers[w.step % linuxWorkers.length], keep: true },
        app.bug === "unlabelled-container-survives" ? 6 : 1,
      ));
    }
    // A session that holds two boxes starts a shell on one while the other
    // idles: give that combination time to reach the grace boundary.
    if (app.bug === "cross-box-shell-renews" && crossBoxSessions.size > 0) {
      // Exactly ONE box per session gets the shell: the other lease must stay
      // idle so the buggy cross-box renewal is the only thing keeping it.
      const shelledSessions = new Set<string>();
      for (const t of manualTasks.slice(0, 3)) {
        if (!t.owner_session || !crossBoxSessions.has(t.owner_session)) continue;
        if (shelledSessions.has(t.owner_session)) continue;
        shelledSessions.add(t.owner_session);
        out.push(choice<FleetAction>({ op: "SessionShellStart", session: t.owner_session, box: t.box_key }, 20));
      }
    }
    // A manual Linux lease's attached shell gets a proxy; exiting it leaves the
    // proxy as the lease's only "liveness" (proxy-keeps-idle-alive).
    if (app.bug === "proxy-keeps-idle-alive") {
      for (const t of manualTasks.slice(0, 3)) {
        if (!t.owner_session) continue;
        if (proxyShellBlocked(t)) continue;
        // Once a shell has exited and left only its proxy, the lease must go
        // idle: starting another shell would hide the very bug we plant.
        const settled =
          (app.simProxies.get(t.box_key)?.has(t.id) ?? false) && !hasAttachedRunning(t);
        if (settled) continue;
        out.push(choice<FleetAction>({ op: "SessionShellStart", session: t.owner_session, box: t.box_key }, 20));
      }
    }
    // A phantom shell needs the clock past the phantom grace and a reaper pass
    // that must not trust the API's stale "running".
    const phantomPending = runningShells.some((s) => s.phantom);
    if (phantomPending) {
      out.push(choice<FleetAction>(
        { op: "AdvanceClock", ms: PHANTOM_SHELL_GRACE_MS + 1_000 },
        app.bug === "phantom-running-shell" ? 40 : 2,
      ));
    }
    for (const t of manualTasks.slice(0, 3)) {
      out.push(choice<FleetAction>({ op: "ToggleLiveProc", taskId: t.id }, 2));
    }
    for (const t of activeTasks.slice(0, 3)) {
      out.push(choice<FleetAction>({ op: "ToggleSimContainer", box: t.box_key, taskId: t.id }, 1));
    }
    out.push(choice<FleetAction>({
      op: "Reap",
    }, forgottenHeld
      ? 100
      : proxyIdle
        ? proxyIdleFresh
          ? 90
          : 1
        : app.bug === "phantom-running-shell"
          ? 40
          : phantomPending
            ? 6
            : app.bug === "cross-box-shell-renews" ||
                app.bug === "proxy-keeps-idle-alive"
              ? 40
              : liveShellHeld
                ? 18
                : silentShell || finishedShell || manualPastGrace || offlineGraceTask
                  ? 14
                  : 6));

    // 6. Physical world chaos & worktree mutations
    const targetW = workerKeys[w.step % workerKeys.length];
    out.push(choice<FleetAction>({ op: "SetLoad", box: targetW, load1: [0.0, 0.07, 0.49, 0.85, 2.8][w.step % 5] }, 2));
    out.push(choice<FleetAction>({ op: "SetDiskLow", box: "worker-1", freeGib: w.step % 2 === 0 ? 7 : 35 }, 1));
    out.push(choice<FleetAction>({ op: "SetMemLow", box: "worker-3", availGib: w.step % 2 === 0 ? 1 : 12 }, 1));
    out.push(choice<FleetAction>({ op: "ToggleOnline", box: targetW }, 1));
    for (const t of manualTasks.slice(0, 2)) {
      if (!boxIsOnline(app, t.box_id)) continue;
      out.push(choice<FleetAction>({ op: "ToggleOnline", box: t.box_key }, 2));
    }
    out.push(choice<FleetAction>({ op: "SetBoxState", box: "worker-3", state: (["active", "draining", "disabled"] as const)[w.step % 3] }, 1));
    out.push(choice<FleetAction>({ op: "SetLegacyBusy", box: targetW, busy: !(app.world.get(targetW)?.legacyBusy ?? false) }, 1));
    out.push(choice<FleetAction>({
      op: "SpawnWorktree",
      box: w.step % 2 === 0 ? "worker-1" : "worker-2",
      repoIdx: w.step % REPOS.length,
      shaIdx: w.step % COMMITS.length,
      dirty: w.step % 3 === 0,
      orphan: w.step % 7 === 0,
      inUse: w.step % 5 === 0,
      unpushed: w.step % 4 === 0,
      taskIdSuffix: activeTasks.length > 0 && w.step % 6 === 0 ? activeTasks[0].id : undefined,
    }, 3));

    // 6b. Poller health: an isolated poll:true broker must admit a stall (and a
    // stop) and clear it after a settled poll; an isolated broker must evict a
    // Tier A probe stuck past 45s instead of joining it forever.
    // Per-size fair FIFO: one isolated probe proves a small grant never demotes
    // a session's earlier large waiter behind another session's later one.
    if (!app.perSizeFairnessProbeDone) {
      out.push(choice<FleetAction>(
        { op: "CheckPerSizeQueueFairness" },
        app.bug === "cross-size-queue-unfair" ? 40 : 2,
      ));
    }
    if (app.pollerHealthChecks < 2) {
      out.push(choice<FleetAction>(
        { op: "CheckPollerHealth" },
        app.bug === "poller-stall-unreported" ||
        app.bug === "stuck-probe-blocks-poller" ||
        app.bug === "dispose-stops-shared-poller"
          ? 30
          : 4,
      ));
    }

    // 7. Virtual clock jumps (staleness, anti-herd, cooldown, GC TTL, dirty TTL)
    out.push(choice<FleetAction>({ op: "AdvanceClock", ms: 15_000 }, 2));
    // A parked Tier A RPC aged past the stall window makes the next refresh the
    // eviction path; give that combination the clock jump it needs.
    out.push(choice<FleetAction>({ op: "AdvanceClock", ms: 46_000 }, parkedTierA ? 10 : 1));
    // 5m: still INSIDE a manual claim's 15m (900s) between-commands grace.
    out.push(choice<FleetAction>({ op: "AdvanceClock", ms: 5 * 60_000 }, 3));
    // 910s: just PAST the 15m (900s) grace, so an idle manual claim must be released.
    out.push(choice<FleetAction>(
      { op: "AdvanceClock", ms: 910_000 },
      forgottenHeld
        ? 100
        : proxyAttached || (shellBug && crossBoxSessions.size > 0)
          ? 60
          : app.bug === "cross-box-shell-renews"
            ? 8
            : liveShellHeld
              ? 12
              : 4,
    ));
    // Past both the 15m idle TTL and the 15m hung threshold. A live shell
    // that has not gone silent yet is pushed toward that boundary.
    out.push(choice<FleetAction>({
      op: "AdvanceClock",
      ms: 16 * 60_000,
    }, forgottenHeld ? 100 : liveShellHeld || (runningShells.length > 0 && !silentShell) ? 12 : 4));
    out.push(choice<FleetAction>({ op: "AdvanceClock", ms: 7 * 3_600_000 }, 1));

    // 8. Broker crash/restart & dynamic SSH box churn
    out.push(choice<FleetAction>({ op: "CrashRestart" }, 1));
    if (app.sshExtras.length === 0) {
      out.push(choice<FleetAction>({ op: "RegisterSsh", key: "lane-99" }, 1));
    } else {
      out.push(choice<FleetAction>({ op: "RemoveSsh", key: app.sshExtras[0] }, 1));
    }

    return out;
  },

  act(w, action) {
    if (action.op === "Pick" || action.op === "BurstPick") w.state.totalPicks += 1;
    if (action.op === "Release") w.state.totalReleases += 1;
    if (action.op === "StartClean") w.state.totalCleans += 1;
    if (action.op === "CrashRestart") w.state.totalCrashes += 1;
    w.hosts.fleet.send(action);
  },

  check(w) {
    const s = w.snapshots.fleet;
    assert(s.releaseCleanupViolations.length === 0, `every-release-cleans:${s.releaseCleanupViolations[0] ?? ""}`);
    assert(s.releaseWhileAliveViolations.length === 0, `no-release-while-alive:${s.releaseWhileAliveViolations[0] ?? ""}`);
    assert(s.loseBetweenCommandsViolations.length === 0, `no-lose-between-commands:${s.loseBetweenCommandsViolations[0] ?? ""}`);
    assert(s.releaseAfterGraceViolations.length === 0, `release-after-grace:${s.releaseAfterGraceViolations[0] ?? ""}`);
    assert(s.childSessionHoldViolations.length === 0, `child-session-holds-lease:${s.childSessionHoldViolations[0] ?? ""}`);
    assert(s.masterTaskCount === 0, "never-assign-master-db");
    assert(s.pickViolations.length === 0, `pick-invariants:${s.pickViolations[0] ?? ""}`);
    assert(s.doubleExclusiveViolations.length === 0, `no-double-exclusive-checkout:${s.doubleExclusiveViolations[0] ?? ""}`);
    assert(s.terminalActiveLockCount === 0, "terminal-tasks-release-locks");
    assert(s.nonCanonicalPaths.length === 0, `canonical-worktree-paths:${s.nonCanonicalPaths[0] ?? ""}`);
    assert(s.gcViolations.length === 0, `no-unsafe-gc:${s.gcViolations[0] ?? ""}`);
    assert(s.bytesReclaimedViolations.length === 0, `gc-bytes-reclaimed:${s.bytesReclaimedViolations[0] ?? ""}`);
    assert(s.unboundExitViolations.length === 0, `no-premature-shell-release:${s.unboundExitViolations[0] ?? ""}`);
    assert(s.metadataWiped.length === 0, `offline-preserves-metadata:${s.metadataWiped[0] ?? ""}`);
    assert(s.nullSampleOnEmpty.length === 0, `no-null-sample-on-empty:${s.nullSampleOnEmpty[0] ?? ""}`);
    assert(s.crashLostTasks.length === 0, `crash-restart-durability:${s.crashLostTasks[0] ?? ""}`);
    assert(s.exclusivePerBoxViolations.length === 0, `no-two-exclusive-per-box:${s.exclusivePerBoxViolations[0] ?? ""}`);
    assert(s.hungShellViolations.length === 0, `hung-run-keeps-lease:${s.hungShellViolations[0] ?? ""}`);
    assert(s.liveManualClaimViolations.length === 0, `never-expire-live-manual-claim:${s.liveManualClaimViolations[0] ?? ""}`);
    assert(s.needsCleanPickViolations.length === 0, `never-pick-needs-clean:${s.needsCleanPickViolations[0] ?? ""}`);
    assert(s.runExitViolations.length === 0, `run-exit-releases:${s.runExitViolations[0] ?? ""}`);
    assert(s.phantomShellViolations.length === 0, `phantom-shell-evicted:${s.phantomShellViolations[0] ?? ""}`);
    assert(s.orphanProxyViolations.length === 0, `no-orphan-proxy-after-release:${s.orphanProxyViolations[0] ?? ""}`);
    assert(s.unlabelledContainerViolations.length === 0, `no-unlabelled-container-after-release:${s.unlabelledContainerViolations[0] ?? ""}`);
    assert(s.reservedCapacityViolations.length === 0, `reserved-capacity-protected:${s.reservedCapacityViolations[0] ?? ""}`);
    assert(s.waitQueueViolations.length === 0, `wait-queue-fairness:${s.waitQueueViolations[0] ?? ""}`);
    assert(s.ownerViewViolations.length === 0, `owner-view-matches-db:${s.ownerViewViolations[0] ?? ""}`);
    assert(s.largeOnSmallViolations.length === 0, `large-never-on-small:${s.largeOnSmallViolations[0] ?? ""}`);
    assert(s.smallBlocksLargeViolations.length === 0, `small-never-blocks-waiting-large:${s.smallBlocksLargeViolations[0] ?? ""}`);
    assert(s.perSizeQueueViolations.length === 0, `per-size-queue-fairness:${s.perSizeQueueViolations[0] ?? ""}`);
    assert(s.pollerHealthViolations.length === 0, `poller-health-honest:${s.pollerHealthViolations[0] ?? ""}`);
    assert(s.stuckProbeViolations.length === 0, `stuck-probe-evicted:${s.stuckProbeViolations[0] ?? ""}`);
    assert(s.pinnedMismatchViolations.length === 0, `pinned-mismatch-fails-fast:${s.pinnedMismatchViolations[0] ?? ""}`);
    assert(s.waiterLifetimeViolations.length === 0, `no-waiter-outlives-caller:${s.waiterLifetimeViolations[0] ?? ""}`);
    assert(s.blockedWhileFreeViolations.length === 0, `never-blocked-while-free:${s.blockedWhileFreeViolations[0] ?? ""}`);
    assert(s.claimKeyViolations.length === 0, `claim-key-live-and-matching:${s.claimKeyViolations[0] ?? ""}`);
    assert(
      s.committedBoxViolations.length === 0,
      `pick-box-matches-committed-task:${s.committedBoxViolations[0] ?? ""}`,
    );
  },
});