# Box Lease Rules & Cgroup Isolation

This document is the authoritative contract for this plugin. Both the plugin (`server/`) and the Tear model (`mbt/fleet.tear.ts`) must match these rules.

## Core Principles

1. **No heartbeats.** Leases are never kept alive by manual heartbeat calls or arbitrary long TTLs. `boxes.heartbeat` does not exist.
2. **Master is never selectable.** `local` (`is_master = 1` / `transport = 'local'`) is excluded unconditionally from `boxes.pick` and `boxes.run`, enforced in both `rankBoxes()` and SQLite triggers.
3. **At most one active exclusive task per box.** Enforced in both `rankBoxes()` (Step 0 hard exclusion) and SQLite partial unique index `idx_fleet_one_excl_per_box`. If every eligible worker already holds an exclusive task, `pick`/`run` returns `ok: false` (never stacks two exclusive tasks on one box, never falls back to master). `readonly` tasks may share a box.
4. **Lease lifetime = live work lifetime (+ 15 min grace for `pick`).**
   - **`boxes.run` (single-shell lease, `shell_id != null`, preferred for standalone commands):** Held while its bound shell (and its cgroup/containers) is running. Released **immediately** when that shell exits (`done` on exit `0`, `failed` otherwise; **0 grace**).
   - **`boxes.pick` (manual multi-step lease, `shell_id == null`):** Use only when multiple commands or background processes must share one lease, and call `boxes.release` explicitly as soon as the workflow finishes (the grace window is a safety net, not the normal exit). Held while **any** of the following is alive on that box:
     - a shell started by `owner_session` or any descendant child/grandchild session (`parentID` lineage);
     - an in-flight remote `edit`, `write`, `patch` (every hunk path and `*** Move to:` target), or `machine.copy` (both `from` and `to` endpoints) call with an explicit machine path started by `owner_session` or any descendant session;
     - any process in the task's systemd user slice (`opencode-task-<id>.slice`, including daemonized `nohup`/`setsid` and `env -i` children), **excluding** the task's own Docker proxy service `opencode-task-<id>-proxy.service`;
     - any Docker container labeled `opencode.task=<id>`;
     - any process carrying `OPENCODE_TASK_ID=<id>` in `/proc/<pid>/environ` (fallback when systemd user slices are unavailable, e.g. macOS).
   - **Grace window (`DEFAULT_GRACE_SEC = 900`, 15 minutes):** For manual `pick` leases, once **nothing** is alive behind the lease, the 15-minute clock starts from when the last shell/process/remote file tool call finished (or from `pick` time if nothing ever ran). Any new shell or tracked remote file tool call from the owner or its descendant sessions stops the clock (including calls running longer than `grace_sec`); when it finishes or fails, the clock restarts without altering `has_run_shell`, `last_exit_code`, `boxes.run` leases, or terminal leases. Once 15 minutes pass with nothing alive and nothing new started, the lease ends (`done`/`failed` if a shell ran, `expired` if idle) and the box is cleaned before reuse.
5. **Hung runs keep the lease.** A running shell with no new output **and** quiet box CPU (`cpu_pct < 5%` or `load1 / cores < 0.08`) for ≥ 15 minutes (`HUNG_AFTER_MS = 900_000`) is flagged `hung_since_ms` + `hung_reason`, **never** expired or released. Operators/watchers must kill the stuck task and explicitly `release`. New output clears `hung_since_ms`.

   **Phantom running shells (exception to "never expire a running shell").** OpenCode's shell API can keep reporting `running` after the remote process died. On an **online Linux box**, once a `running` shell has been silent for `PHANTOM_SHELL_GRACE_MS = 60 s` past its start / last output growth, the reaper cross-checks the task's cgroup, Docker labels and `/proc` fallback. If that probe answers `ALIVE=0`, the shell is a phantom: a bound `boxes.run` lease is expired and cleaned immediately, while a manual `pick` evicts the dead shell but keeps its between-commands grace before the claim ends. A probe that cannot answer `ALIVE=1`/`ALIVE=0` never expires anything.
6. **Clean before reuse — NO exception for clean exits.** Whenever a lease ends **by any path** (`boxes.run` exiting `0` or non-zero, explicit `boxes.release`, 15-minute post-grace release, or expiry), the box is marked `needs_clean = 1` (hard-excluded from `pick`/`run`) until cleanup succeeds:
   - So a `boxes.run` that leaves a daemonized process in the background gets it killed when its shell exits (intended).
   - If background processes (e.g. MySQL) must survive across several commands, use `boxes.pick` and run all commands under that one claim; processes stay alive for the claim's lifetime and die on release.
   - stops `opencode-task-<id>.slice` and its Docker proxy unit `opencode-task-<id>-proxy.service` (`systemctl --user stop`, killing every scope, daemon, `nohup`, `setsid`, and env-cleared child);
   - removes Docker containers, networks, and volumes labeled `opencode.task=<id>` (`docker rm -f` / `network rm` / `volume rm` — **no Ryuk**);
   - stops the task's per-task Docker labeling proxy socket (if started);
   - falls back to `TERM → 1s → KILL` on `OPENCODE_TASK_ID=<id>` processes when systemd is absent;
   - clears `needs_clean = 0` once cleanup completes.
   - **Unlabelled sweep on exclusive release:** when the box has **0 active leases** after a lease ends, also removes containers with no `opencode.task` label and Testcontainers networks/volumes — except containers explicitly marked `opencode.keep=true`.
   - **Idle-box safety sweep:** when a Linux worker has **0 active leases**, stops stray `opencode-task-*.slice` units and `opencode-task-*-proxy.service` units, kills stray `OPENCODE_DOCKER_PROXY_TASK=` proxies, and removes stray labeled and unlabelled (non-`opencode.keep`) containers and Testcontainers networks/volumes so leaked Testcontainers/DBs cannot accumulate.

## Idempotent Claims (`claim_key`)

`claim_key` lets a caller retry a claim after a transport hiccup without starting a second task. It is
idempotent **only for a live claim that matches the request**:

- The row holding the key must still be live: `status` is `claimed` or `running`. Finished rows
  (`done`, `failed`, `cancelled`, `expired`) never satisfy a retry.
- If the request pins `box`, the live row must be on that exact box. Unpinned retries may return the live
  row from any box.

When either condition fails the request is a **new** claim:

- A finished key, or a live key held by a different box, is freed lazily inside the `BEGIN IMMEDIATE`
  transaction right before the new claim is inserted: `UPDATE _fleet_task SET claim_key = NULL WHERE id = <old>`.
- The old row keeps its `status`, lease, repo locks and cleanup history untouched: only the key moves.
- If no new claim is created (no eligible box, `dry_run`, a long request refused by the reserve), the old
  row keeps its `claim_key`.
- `boxes.pick` never answers a retry with a finished task or a different pinned box.

### The reported box is the committed box

`pick` ranks boxes before it writes, but ranking is only a proposal: the lease that ends up in SQLite is
the authority. For every non-`dry_run` `pick` that returns `ok: true`:

- `box` (and `task.box_key`, and `selected.box_key` whenever `selected !== null`) **always** names the
  committed live `_fleet_task` row's box. It is never a stale pre-commit ranking candidate, and `selected`
  never describes a different box from the row that was actually claimed.
- In particular, when `db.claimTask()` returns an existing live claim (a `claim_key` retry), `selected`
  is either `null` or rebuilt from that committed row; `winner` from the fresh ranking is never reported
  for it.
- A `pick` that re-reads its own claim and finds it is no longer `claimed`/`running` fails with an
  explicit invariant error instead of reporting a dead task as `ok: true`.
- `dry_run` reports `box: winner.box_key` because nothing is committed; `ok: false` reports `box: null`.

Concurrent `exclusive` picks serialize inside `BEGIN IMMEDIATE` (enforced additionally by the SQLite
partial unique index `idx_fleet_one_excl_per_box`), so two fresh exclusive claims can never be assigned
to the same box, and every successful result names the one box that really holds the lease.

Freeing the key is a single-row `UPDATE` over the existing unique index, so no SQLite table rebuild is
needed and it is safe with live active claims in WAL.

## Reserved Capacity

Long work must never eat the last free worker, or the next short `test`/`verify` has nowhere to go.

- **What counts as long:** `mode: "readonly"` is never long. Otherwise `long: true` is long and `long: false` is
  short. With neither, a `kind` of `hunt`, `long`, `campaign`, `fuzz`, `soak` or `benchmark` (trimmed,
  lowercased) is long, and so is `est_duration_min >= 15` (`DEFAULT_LONG_DURATION_MIN`). Everything else —
  plain `pick`, `boxes.run` without long flags, `kind: "test"`, `kind: "verify"` — is short.
- **The reserve:** the broker keeps `reservedFreeBoxes` free workers for short work, 1 by default
  (`DEFAULT_RESERVED_FREE_BOXES`). Override it with `PluginOptions.reservedFreeBoxes` or the
  `OPENCODE_BOXES_RESERVED_FREE` environment variable. `rankBoxes()` itself defaults the request's
  `reserved_free_boxes` to 0, so the pure ranker keeps its old behavior unless a caller opts in.
- **Free worker:** a non-master candidate whose state is `active`, whose last probe is inside
  `STALE_AFTER_MS`, with `needs_clean = 0`, no active exclusive task, and which matches the request's
  `os`/`arch`/`need_paired` when they are given.
- **The gate:** a long request is refused when the number of free workers is at or below the reserve. Every
  ranked row moves to `excluded` with
  `reserved for short work (<free> free <= <reserved> reserved)`. A pinned `box` does not bypass it: long work
  cannot take the reserved capacity even when it names the box.
- **Short work is never blocked** by the reserve, so a `test` or `verify` can always use the last free box.

## Fair FIFO Waiting Queue

Instead of polling until a box frees up, a caller can wait in a queue that is drained as capacity appears.

- **Opting in:** `boxes.pick`/`boxes.run` accept `queue: true`, which waits `DEFAULT_QUEUE_WAIT_MS` (5 min), or
  an explicit `queue_wait_ms` (capped at `MAX_QUEUE_WAIT_MS`, 30 min). On `boxes.pick`, `wait_ms` is accepted as
  an alias for `queue_wait_ms`; on `boxes.run`, `wait_ms` still means the command-exit wait.
- **Immediate first:** the queue first tries `pick()` synchronously. An `ok` result, a `dry_run`, or a wait of 0
  returns at once; only a real refusal enqueues.
- **Fairness across sessions:** waiters are ordered by the session's last grant (oldest first) and then strictly by
  enqueue order. An anonymous waiter has no grant history, so it is plain FIFO. After a grant the session moves to
  the back of the line, which turns `A1, A2, B1` into grants of `A1, B1, A2`.
- **No head-of-line blocking:** the drain walks the fair order and skips a waiter that cannot pick (a long `hunt`
  needing the reserved last box) so a short `test` behind it can still take that box.
- **Drains on capacity:** every path that can free or clean a box drains the queue: `release()`,
  `cleanExpiredBox()` (right after it clears `needs_clean`), `setState("active")`, `register()`, the end of a
  `reapTasks()` pass, and `refresh()` after the Tier A probes land.
- **Timeouts and shutdown:** a waiter that reaches its deadline resolves `ok: false` with
  `queue wait timed out after <ms>ms`; `broker.stop()` resolves every remaining waiter with `broker stopped`
  and detaches its durable ticket in SQLite (`retryable: true`, `wait_id`, `retry_until_ms`) when retained.
  A grant returns the normal pick result plus `queued_wait_ms`, the time spent waiting.
- **Durable tickets across reload and restart:** active tickets (`_fleet_wait`), monotonic enqueue/grant counters
  (`_fleet_meta`), and per-`(size, session)` last-grant epochs (`_fleet_wait_grant`) live in SQLite. Only
  placement/display fields are stored in `request_json` (never `boxes.run`'s `command`). Granting a queued
  waiter claims the task, deletes the ticket, and updates `_fleet_wait_grant` inside one `BEGIN IMMEDIATE`
  transaction, fenced by the owning broker id so a superseded broker cannot grant.
  - **No ghost grants:** on `broker.stop()` (or on boot when a prior broker crashed without stopping), tickets
    transition to `detached` with `reconnect_until_ms = min(deadline_ms, now + queueReconnectGraceMs)`
    (default `DEFAULT_QUEUE_RECONNECT_GRACE_MS = 30 s`, max `300 s`, `0` disables retention). Repeated
    reloads never extend an already-detached ticket. A detached ticket is never granted a lease; instead, an
    exclusive detached ticket temporarily holds one matching eligible box against callers strictly behind it
    in fair order (no head-of-line blocking for short, `readonly`, other-size, or differently pinned work)
    until it is resumed, withdrawn, or expires.
  - **Safe retry:** when a shared broker is swapped while another Location still holds a reference, the live
    proxy re-attaches in-flight `pickOrWait` and pre-claim `run` calls to the replacement broker (up to 8
    times), preserving `wait_id`, `seq`, `enqueued_at_ms`, and `deadline_ms`, and withdrawing the ticket if
    the caller aborted during the swap. When the last holder closes (e.g. a single-Location reload, where the
    host runs cleanup before the new `setup()`), the call returns `ok: false, reason: "broker stopped",
    retryable: true, wait_id, retry_until_ms`. Retrying with `wait_id` (same session and placement
    constraints) resumes the ticket or fails without claiming/enqueueing fresh if it is no longer active;
    retrying with `claim_key` returns a live matching lease (`existing_claim: true`), resumes a matching live
    ticket, or enqueues fresh at the tail once expired (or if the same session changes placement constraints).
    Cross-session reuse of a queued `wait_id` or `claim_key` is refused. A duplicate retry of an already
    attached ticket supersedes the earlier caller (`queue wait superseded by retry`) so only one caller can
    receive the grant.
  - **Bounded cleanup:** expired tickets are deleted on drain, boot, stop, and `pruneTelemetry()`, and a
    single `unref`'d timer wakes the queue when the earliest detached ticket expires. Surviving detached
    tickets are capped at `MAX_DETACHED_WAITS` (500, keeping earliest `seq`); `_fleet_wait_grant` is pruned
    past `WAIT_GRANT_RETENTION_MS` (7 days, preserving active waiters) and strictly capped at
    `MAX_WAIT_GRANT_ROWS` (1,000, keeping the newest grants).
- **Visibility:** `listWaitQueue()` and `FleetSnapshot.wait_queue` expose each waiter's position, session, title,
  kind, length, mode, deadline, `state` (`attached` or `detached`), and `reconnect_until_ms`. `FleetSnapshot`
  also reports `reserved_free_boxes` and `free_workers`.
- **Virtual clocks:** deadline checks use the broker's `now()` inside `drainWaitQueue()`, so the timers are only a
  hint; a fake clock and an explicit drain fully control the queue in tests.

## Periodic Poller Liveness

The 15 s Tier A poll is what makes a box online and pickable, so a poller that stops silently is a fleet-wide outage. It is now observable and self-healing.

- **Honest `polling`.** `FleetSnapshot.polling` (and `boxes.list.polling`) is true only while the poller is
  live: the broker was started, nobody called `stop()`, and its timers are still armed. It is no longer the
  static `poll` option.
- **Stall reporting.** `boxes.list` also returns `last_poll_at_ms`, `poll_age_ms`, `poll_stalled` and
  `poll_stall_reason`. A poller that is off/stale for more than `POLL_STALL_AFTER_MS = 45 s` (three missed
  ticks) reports `poll_stalled: true` with the reason: `poll timer stopped`, `last poll <n>s ago`, or
  `no completed poll since start`.
- **Shared poll timestamp.** `last_poll_at_ms` is also persisted in `_fleet_meta`, and a snapshot reports the
  newest value it has seen (its own or the shared one). Every Tier A tick ends with `lastPollAtMs = now()` after
  `Promise.allSettled`, so one failing box cannot freeze the timestamp.
- **Hot-reload forwarding.** `getSharedBroker()` hands out a live proxy that always resolves the process-global
  registry's current broker for the database path. The module generation is keyed by a SHA-256 fingerprint of
  `server/poller.ts` and its transitive local runtime imports (`Symbol.for`), so per-Location re-evaluations of
  the same source revision share one live broker (preserving listeners, running shells, and in-flight state).
  When a newer evaluation loads a changed source revision it replaces that entry and stops the old broker (an
  earlier evaluation never downgrades a newer one, while a freshly evaluated rollback replaces it); older
  Locations keep working through the proxy instead of holding a stopped broker that reads fresh SQLite but never
  polls. If the entry is disposed while a holder is still alive, the next call lazily revives a fresh broker
  instead of leaving that Location with a dead poller.
- **Cross-generation holders and listeners.** Each `getSharedBroker()` handle registers a symbol in a
  process-global holder set for its database path, shared by every module generation. A generation swap replaces
  the entry without resetting that set, so disposing a newer Location's handle keeps the shared poller alive
  while any older Location still holds it; only the last holder across all generations stops and closes the
  broker. `onChange` listeners registered through the shared proxy are likewise tracked per database path: a
  swap or revival detaches them from the old broker and attaches them to the live one, their original
  unsubscribe callbacks remove them from whichever broker is live, and releasing the last holder clears them.
- **Timer self-heal.** If anything stops a `poll: true` shared broker's timer while holders remain (a stale
  `stop()`, a disposed generation), the next broker access restarts it, so `boxes.list` / `boxes.pick` /
  `boxes.run` cannot be stranded on `poll_stall_reason: "poll timer stopped"`.
- **Stuck-probe eviction.** A Tier A probe that stays in flight for `POLL_STALL_AFTER_MS` is aborted (its
  transport `AbortSignal` fires), dropped from the in-flight map and recorded as
  `Tier A probe stalled (>45s); evicted`, and the same tick starts a fresh probe. Later ticks never join the
  wedged promise forever.
- **Tier B never blocks a tick.** On a periodic tick (`refresh()` with no explicit `repos`), a due checkout scan
  runs in the background; only an explicit `refresh({ repos: true })` awaits it.

## One Owner View (`boxes.list`)

`boxes.list` is the single read for "who owns this box right now", for operators and Sauron alike.

- Every box in the snapshot carries `connection`, `status`, `load` (latest `load1` or null), `free_ram_mb`
  (latest available RAM, rounded) and `claims`.
- A claim is a `TaskOwnerView`: `task_id`, `title`, `kind`, `is_long`, `mode`, `status`, `owner_session`,
  `owner_session_title`, `created_at_ms`, `claimed_sec`, `idle_sec` (seconds since its last heartbeat or creation,
  whichever is later), `lease_kind` (`"run"` or `"pick"`), `has_run_shell`, `grace_remaining_sec` (whole seconds
  left in a manual `pick`'s grace window while no tracked shell is running, else `null`), `hung` and `hung_reason`.
- Session titles are resolved through the transport's `getSessionTitle`, cached (bounded at 500 sessions) and shared
  with the parent-session lookup: one `GET /api/session/:id` fills both. `snapshotWithTitles()` refreshes any title
  the cache lacks before it takes the snapshot, with a tight timeout so `boxes.list` never fails on a slow server.
- The same snapshot carries the wait queue, so one call shows live claims and who is waiting for a box.
- It also carries the poller's health (`polling`, `last_poll_at_ms`, `poll_age_ms`, `poll_stalled`,
  `poll_stall_reason`), so one call shows both who owns a box and whether its telemetry is still landing.
- **Sizing stats (`stats`).** `boxes.list` and the `snapshot` RPC accept an optional `stats_window_hours`
  (default 24, capped at 168 to match `TASK_RETENTION_MS`, `0` for live-only) and return `FleetSizingStats`
  overall and split by `by_size.small` / `by_size.large` (with `workers`, `online_workers`, `free_workers`):
  - `queue`: settled waits persisted in `_fleet_queue_wait` (pruned with `TASK_RETENTION_MS`; immediate
    non-queued picks are excluded) — `count`, `granted`, `timed_out`, `cancelled`, `stopped`, `pinned`,
    `total_ms`, `avg_ms`, `p50_ms`, `p95_ms`, `max_ms`, `unpinned_avg_ms`, `unpinned_max_ms` (separating
    single-box pin contention from fleet shortage), plus live `current_count` and `current_max_ms`.
  - `claims`: finished lease counts (`ended`, `run_count`, `pick_count`, `exclusive_count`, `expired_count`,
    `grace_ended_count`, `unused_pick_count`), full claim durations (`claimed_sec_total`/`avg`/`p50`/`p95`/`max`),
    manual-pick trailing idle time (`idle_tail_sec_total`, `pick_idle_tail_sec_avg`, `idle_tail_sec_max`),
    window-clipped exclusive utilization (`exclusive_claimed_sec_in_window`, `exclusive_idle_tail_sec_in_window`,
    including active exclusive leases), and active lease totals (`active_count`, `active_pick_count`,
    `active_claimed_sec_total`, `active_idle_sec_total`, `active_idle_sec_max`). `releaseTask` preserves
    `heartbeat_at_ms` for manual `pick` leases (matching `expireTask`; releasing while a tracked shell is still
    running updates it first), so trailing idle after the last recorded activity survives release. Earlier
    gaps between commands of a multi-step `pick` are not included in `idle_tail_sec_*`.

## Edge-Case Rules (Authoritative)

| Edge Case | Rule |
| --- | --- |
| **Box offline inside freshness window (`now - last_seen_ms <= 45 s`)** | **Fail closed.** When a liveness probe fails transiently while the box is still within `STALE_AFTER_MS`, keep the lease so a network blip never hands out a live box. |
| **Box offline or stale past freshness window (`now - last_seen_ms > 45 s`)** | **Must not hold forever.** Once the box is stale/offline **and** `now - last_activity >= grace`, expire the lease and set `needs_clean = 1`. Cleanup runs automatically when the box comes back online. |
| **Shell started *before* `boxes.pick()` (pre-pick / unattached shell)** | **Adopted.** Live remote shells arriving via `shell.created` with no active lease are kept in a bounded `unattachedShells` map. Once the owner (or an ancestor session) picks that box, `reapTasks()` adopts the still-running shell and holds the lease until it exits + grace. |
| **Explicit `boxes.release()` while a shell is still running** | Release ends the released task immediately (a late exit never revives it), **and** moves any still-running tracked shell back to `unattachedShells` (until it exits). If the same session picks that box again while that shell is still running, the new lease sees it as live work. |
| **Child / grandchild session shells** | Count identically to the owner session's own shells for manual `pick` leases, using cached `GET /api/session/:id` `parentID` lineage (depth ≤ 16). |
| **`boxes.run` task whose bound shell exited** | Single-shell scope: releases immediately on bound shell exit (0 grace), regardless of unrelated session shells on the box. |
| **Silently exited shell (lost `shell.exited` event)** | Discovered by `reapTasks()` via `GET /api/shell/:id`. For manual `pick`, the 15-minute grace starts when the reaper observes the exit. For `boxes.run`, it releases immediately. |
| **Legacy pre-upgrade leases (`grace_sec IS NULL`)** | Ignore old far-future `lease_expires_at_ms`. Apply `DEFAULT_GRACE_SEC` (900 s), checking `opencode-task-<id>.slice`, `OPENCODE_TASK_ID`, and active non-probe `opencode-link` or `opencode-worker` child processes before expiring. |

## Cgroup & Docker Wrapping

- On Linux workers with systemd user sessions (`XDG_RUNTIME_DIR=/run/user/<uid>` and `systemctl --user`), task shells run inside a per-task user slice:
  ```sh
  systemd-run --user --quiet --scope --slice=opencode-task-<id>.slice -- sh -c '<cmd>'
  ```
  Each task gets a single slice (`/workloads.slice/user@<uid>.service/opencode.slice/opencode-task.slice/opencode-task-<id>.slice`), allowing multiple concurrent scopes under the same task without unit-name collisions.
- **Task slice memory limits (`MemoryHigh` / `MemoryMax`):** before starting the Docker proxy or command scope on Linux, `wrapCommandInTaskScope` applies runtime memory limits (`systemctl --user set-property --runtime`) to `opencode-task-<id>.slice` so a runaway task is throttled and OOM-killed inside its own slice instead of taking down the worker:
  - **Ceiling and headroom:** `max_ceiling` is the minimum of physical RAM (`/proc/meminfo` `MemTotal`) and every finite `memory.max` on the task slice's ancestor cgroups up to `/sys/fs/cgroup` (starting from the task slice's parent, never the task slice itself; `max` and sentinel values `>= 1 PiB` are ignored). Worker headroom matches `rankBoxes()`: `max(MIN_RAM_RESERVE_BYTES, ceil(ceiling * DEFAULT_RAM_RESERVE_RATIO))` (15%, minimum 1.5 GiB). Ceilings are floored to whole MiB and reserves are rounded up to whole MiB so limits are page-aligned and never reserve less than the target headroom.
  - **Limits:** `MemoryMax = max_ceiling - reserve`, and `MemoryHigh = floor(MemoryMax * 0.9)` (`TASK_MEMORY_HIGH_RATIO`, leaving a 10% reclaim buffer before OOM), alongside `MemoryAccounting=yes`. If an ancestor cgroup also sets a finite `memory.high`, `MemoryHigh` is further capped at `max(460 MiB, ancestor_high - reserve(ancestor_high))` so the task throttles before the ancestor throttles the worker, while staying strictly below `MemoryMax`.
  - **Scoped to the task slice only:** only `opencode-task-<id>.slice` is changed, and only with `--runtime`. Parent slices (`opencode-task.slice`, `opencode.slice`, `user@<uid>.service`, `user.slice`), system units, `sysctl`, and persistent systemd config are never modified. Cleanup and the idle-box sweep remove only `50-MemoryAccounting.conf`, `50-MemoryHigh.conf`, and `50-MemoryMax.conf` under `/run/user/<uid>/systemd/user.control/opencode-task-<id>.slice.d` (and remove the directory if empty).
  - **Idempotent and safe fallback:** the step runs in a quiet subshell (`|| true`) before `systemd-run`. It skips setting limits — without failing, re-running, or polluting the command's output or exit code — on macOS, when `systemd-run`/`systemctl`/`awk` or the user bus is absent, on cgroup v1 (no `/sys/fs/cgroup/cgroup.controllers`), when `memory` is not delegated to the user manager, when no valid ceiling is readable, when `MemoryMax` would be under `512 MiB` (`MIN_TASK_MEMORY_MAX_BYTES`), when the slice already has a finite `MemoryMax` (from an earlier command of the same `pick` or an operator override), when the slice's live `memory.current` is already at or above `MemoryMax`, or when `systemctl --user start`/`set-property` fails.
  - **Boundaries:** limits apply per task slice, so concurrent `readonly` tasks each get their own cap rather than a shared parent cap. Containers started through a rootful Docker daemon stay in Docker's own cgroup unless `OPENCODE_DOCKER_CGROUP_PARENT` places them in the task slice. `MemorySwapMax` is not modified.
- **Liveness:** any non-empty `cgroup.procs` under the task slice (recursively, **pruning** `opencode-task-<id>-proxy.service`) OR `docker ps -q --filter label=opencode.task=<id>` is non-empty OR a `/proc/<pid>/environ` carries `OPENCODE_TASK_ID=<id>` (skipping any `opencode-docker-proxy` process).
- **Docker proxy (`server/docker-proxy.ts`):** a tiny zero-dep Bun Unix-socket HTTP proxy started per task at `/run/user/<uid>/opencode-docker-<id>.sock` forwarding to `/var/run/docker.sock`. On Linux it runs as its own transient service `opencode-task-<id>-proxy.service` **inside** the task's slice, with `OPENCODE_TASK_ID` stripped and `OPENCODE_DOCKER_PROXY_TASK=<id>` set instead; it is excluded from liveness and cleanup kills it with the slice. When `systemd --user` is unavailable it is started with `nohup` and its pid is kept in `/run/user/<uid>/opencode-docker-<id>.pid`; a stale socket without a live pid is cleaned and the proxy booted again. It injects `Labels["opencode.task"] = "<id>"` on container, network, and volume creation (`POST .../containers/create`, `.../networks/create`, `.../volumes/create`), and sets `HostConfig.CgroupParent` when configured. Task shells receive `DOCKER_HOST=unix:///run/user/<uid>/opencode-docker-<id>.sock` and `TESTCONTAINERS_RYUK_DISABLED=true` (no Ryuk).
- **Hook coverage:**
  - `boxes.run` wraps commands directly before `POST /api/shell`.
  - Regular `tools.shell({ workdir: "worker-N:..." })` calls during a manual `pick` are wrapped via `ctx.tool.hook("execute.before")` when the plugin matches the session (or ancestor) to an active lease on `worker-N`. (Requires zero changes to `opencode-link` or `opencode-worker`.)
  - Remote `edit`, `write`, `patch`, and `machine.copy` (`machine_copy` effective name, or `machine.copy` on top-level `execute.before`) are tracked via `ctx.tool.hook("execute.before")` and `ctx.tool.hook("execute.after")` (both `completed` and `error` statuses), with `session.tool.success`/`session.tool.failed`, `experimental.job.updated`, `session.deleted`, `session.execution.interrupted`, and `session.execution.failed` clearing calls that end without `execute.after` (while keeping backgrounded Code Mode jobs alive until they settle or the session is deleted).


## Box Sizes (`small` / `large`)

Worker sizes are derived automatically from probed hardware (never a hand-kept list):

- **`large` box:** `cores >= 8` **and** total RAM `>= 12,000 MiB` (e.g. 8 vCPU / 16 GB exe.dev VMs and 10-core / 16 GB Macs, tolerating kernel-reserved RAM below nominal 16 GiB).
- **`small` box:** everything else (including 4 vCPU / 8 GB VMs, unresized 4 vCPU / 16 GB VMs, and unprobed boxes until telemetry reports `>= 8` cores and `>= 12,000 MiB` RAM).

Request classification (`pick` / `run` accept `size?: "small" | "large"`, **default `"small"`**):

- **`large` request:** `size: "large"`, **or** `est_cores > 4`, **or** `est_ram_mb > 6000`. Use for Rust/cargo and Swift builds, Tear campaigns, database (`mysqld`/`clickhouse`) validations, big browser/screenshot batches, or anything needing more than 4 cores or 6 GB RAM.
- **`small` request:** everything else (agent edits, light tests, docs, single renders).

Placement, reserved capacity, and queueing rules:

- **`large` requests only get `large` boxes.** `small` boxes are hard-excluded; a `large` request never silently lands on a `small` box. Unpinned `large` requests with `queue: true` / `queue_wait_ms` / `wait_ms` wait in the fair `large` queue until a `large` box frees.
- **Pinned static/hardware mismatches fail fast (never queued).** When `box` is pinned to a worker whose hardware or static capability can never satisfy the request — wrong size (`small` box for a `large` request), `est_cores > box.cores`, `est_ram_mb > box total RAM`, master box, unknown box, or OS/arch mismatch — `pick` / `run` returns immediately (`ok: false`, `unsatisfiable: true`, **never** waits in the queue) with a direct, plain-English reason naming the pinned box's actual cores & RAM and the request's needs (e.g. `worker-1 is small (4 cores, 7.8 GB); this request needs large (est_cores 8, est_ram_mb 12000)`), without burying it behind `not pinned box` entries.
- **`small` requests prefer `small` boxes.** When a `small` box is eligible, it always ranks ahead of `large` boxes. A `small` request may fall back to a free `large` box **only** when no `small` box is free **and** no `large` request is waiting in the queue (otherwise `large` boxes are held with `"large box held for waiting large request"`).
- **Per-size reserved capacity:** `reserved_free_boxes` (default `1`) is enforced independently per box size. A long exclusive request cannot take a box of size `S` when `free_workers_by_size[S] <= reserved_free_boxes`. Short requests can take the last free box of their eligible size(s) (subject to not stealing a `large` box from a waiting `large` request).
- **Per-size fair FIFO waiting queue:** round-robin fairness (`lastGrantedSeq`) is tracked per `(size, session)` so grants of one size never penalize a session's fairness in the other size. On every drain, waiting `large` requests are tried before `small` requests so freed `large` boxes go to waiting `large` work first.
- **`boxes.list`:** reports `size` (`"small" | "large"`) on each box, `size` on each `wait_queue` entry, and top-level `free_workers_by_size: { small, large }` alongside total `free_workers`. Each `wait_queue` entry also carries its pinned `box` (a pinned waiter waits for that box only, even while others are free), its `claim_key`, and `blocked_reason` (why the last grant attempt refused it).
- **No head-of-line blocking.** Every drain tries every waiter in fair order and skips the ones it cannot grant; a waiter only holds back requests that need the same boxes. A small request with a free small box is granted at once whatever large waiters are queued, and one waiter's failing pick never stalls the waiters behind it.

## Queued Waits End With Their Caller (#240)

A queued `boxes.pick` / `boxes.run` wait lives exactly as long as the call that queued it.

- **Abort.** The tool call's `signal` (and an RPC call's `signal`) is passed into `pickOrWait`. Cancelling the Code Mode job, stopping the agent, interrupting the call or dropping the RPC connection removes the waiter from the queue at once; the call returns `ok: false, reason: "queue wait aborted"`. A caller that already aborted never claims a box, and a grant that lands after the abort is released (`cancelled`) instead of being orphaned until grace.
- **Session end.** `session.deleted`, `session.execution.interrupted` (except `reason: "shutdown"`, which the host emits while keeping the session's execution claim for restart recovery) and `session.execution.failed` withdraw every attached or detached waiter that session owns.
- **Explicit withdraw.** `boxes.cancel_wait({ id | claim_key | session_id })` (no argument: the caller's own session) withdraws queued waits; `boxes.release({ task_id: "wait_…" })` accepts a wait id too. Pick results carry `wait_id`.
- **Motivating report (#240, 2026-12-12).** A cancelled background job's child agent left its `size: "large"` pick at the head of the queue for minutes. The small waiters seen "stuck" next to it with 11 free small boxes were pinned (`box:`) to a box another session claimed between their dry-run preview and their pinned pick; the queue held them for that box, and `boxes.list` did not show the pin.

## Tear Model Invariants (`mbt/fleet.tear.ts`)

Standing rule: every box-tool bug becomes a named invariant checked after every step in `mbt/fleet.tear.ts` with a planted bug proving the invariant catches it.

| # | Invariant | What it enforces (and motivating bug) | Planted bug(s) |
| --- | --- | --- | --- |
| 1 | `every-release-cleans` | Every lease end (including clean exit 0) sets `needs_clean = 1` and sweeps leftovers (clean-exit daemon/container leaks). | `clean-release-skips-cleanup` |
| 2 | `no-release-while-alive` | Reaper never ends a lease with a live bound shell, session shell (direct or pre-pick adopted/unbound), cgroup proc, or labeled container (premature reap bugs). | `release-while-alive`, `ignore-pre-pick-shell`, `drop-shell-on-release`, `reap-drops-unbound-shell` |
| 3 | `no-lose-between-commands` | Manual `pick` lease is never dropped inside its 15-minute inter-command grace window (dropped multi-step workflows). | `lose-between-commands` |
| 4 | `release-after-grace` | Idle manual `pick` past grace (including offline/stale boxes or after adopted shell exit) is released/expired (idle claims stuck forever on `worker-1/2/3/6`, proxy env match, cross-box renewal). | `hold-past-grace`, `hold-after-adopted-shell-exits`, `hold-offline-forever`, `proxy-keeps-idle-alive`, `cross-box-shell-renews` |
| 5 | `child-session-holds-lease` | Subagent child/grandchild session shells hold the parent's manual lease on the same box (including sibling `readonly`+`exclusive` leases). | `ignore-child-session`, `drop-shell-on-release` |
| 6 | `never-assign-master-db` | Zero active or historical tasks in `_fleet_task` ever target master (`local`), enforced by ranker + SQLite triggers. | `pick-allows-master` |
| 7 | `pick-invariants` | Master never picked, sort keys ordered monotonically, multi-repo coverage non-increasing `C4 <= C3 <= C2 <= C1`. | `pick-allows-master` |
| 8 | `no-double-exclusive-checkout` | Two active tasks never hold conflicting exclusive locks on the same checkout path. | `double-exclusive-box` |
| 9 | `terminal-tasks-release-locks` | Terminal tasks (`done`/`failed`/`cancelled`/`expired`) have zero `active_lock = 1` rows in `_fleet_task_repo`. | — (structural DB invariant) |
| 10 | `canonical-worktree-paths` | Every assigned ephemeral worktree path is canonical/absolute under `zz_worktrees`, never raw `~/`. | — (path normalization bug) |
| 11 | `no-unsafe-gc` | Worktree GC never deletes master checkouts, active task locks, or worktrees in use by a live process. | `gc-deletes-active` |
| 12 | `gc-bytes-reclaimed` | Reported `bytes_reclaimed` is never negative and matches before/after free disk deltas. | — (GC reporting invariant) |
| 13 | `no-premature-shell-release` | Unbound session shell exit never releases another task's bound `boxes.run` lease. | `unbound-shell-releases` |
| 14 | `offline-preserves-metadata` | Going offline/stale never wipes discovered `os`/`arch` metadata on a live box row. | — (re-discovery wipe bug) |
| 15 | `no-null-sample-on-empty` | An empty Tier A probe records an error instead of inserting an all-null sample or clearing `last_error`. | `empty-probe-clears-error` |
| 16 | `crash-restart-durability` | Mid-flight broker crash/restart onto the same SQLite WAL preserves all active tasks (and `removeBox` refuses active tasks; pinned in `mbt/tear.pins.json`). | — (pinned `removeBox` cascade bug) |
| 17 | `no-two-exclusive-per-box` | At most one active `exclusive` task per box at any time, including concurrent `BurstPick` bursts (`worker-8` double-booking incident). | `double-exclusive-box` |
| 18 | `hung-run-keeps-lease` | A live-but-silent bound shell on a quiet box past 15 m is flagged `hung_since_ms` and keeps its lease and repo locks. | `expire-hung-shell` |
| 19 | `never-expire-live-manual-claim` | An idle manual claim with a live `OPENCODE_TASK_ID` process on an online box is renewed, never expired. | `release-while-alive` |
| 20 | `never-pick-needs-clean` | No box with `needs_clean = 1` is ever selected by `pick` or `run`. | `clean-release-skips-cleanup` |
| 21 | `run-exit-releases` | Bound `boxes.run` shell exit releases its lease immediately (0 grace), including silently exited shells. | `run-leaks-lease` |
| 22 | `phantom-shell-evicted` | Shell reporting `"running"` past 60 s silence with `ALIVE=0` on an online Linux box is expired (`run`) or evicted once (`pick`), even when a sibling exited silently on the same tick (`worker-6` phantom shell). | `phantom-running-shell` |
| 23 | `no-orphan-proxy-after-release` | Per-task `opencode-docker-proxy.js` unit/process never survives cleanup, and `cleanBox()` never clears `needs_clean` before sweeping it. | `proxy-survives-release` |
| 24 | `no-unlabelled-container-after-release` | Unlabelled legacy Testcontainers leftovers are removed on exclusive release / idle sweep, while `opencode.keep=true` containers are preserved (`worker-6/10` 10 h leftovers). | `unlabelled-container-survives` |
| 25 | `reserved-capacity-protected` | Long/hunt exclusive picks cannot take the last `reserved_free_boxes` free worker(s); short picks can. | `hunt-takes-reserved-box` |
| 26 | `wait-queue-fairness` | Queued `pickOrWait` requests grant fairly across sessions (round-robin FIFO, no head-of-line blocking behind long waiters) and match `wait_queue` snapshot order. | `queue-unfair-fifo` |
| 27 | `owner-view-matches-db` | `boxes.list` flat owner view (`connection`, `status`, `claims[]` with session title, `kind`, `idle_sec`, `reserved_free_boxes`) matches SQLite exactly. | `owner-view-missing-claim` |
| 28 | `poller-health-honest` | `boxes.list` reports actual timer state (`polling`, `poll_stalled`, `poll_stall_reason`), and disposing a second/newer-generation Location never stops a live shared poller. | `poller-stall-unreported`, `dispose-stops-shared-poller` |
| 29 | `stuck-probe-evicted` | A Tier A probe wedged in `inFlightA` past `POLL_STALL_AFTER_MS` (45 s) is aborted and evicted so periodic polling advances `last_poll_at_ms`. | `stuck-probe-blocks-poller` |
| 30 | `claim-key-live-and-matching` | `pick` never returns a finished task for a reused `claim_key`, and never returns a live claim on a different box than pinned (`diagrams` `worker-5`/`worker-13` incident). | `reuse-finished-claim-key` |
| 31 | `pick-box-matches-committed-task` | Every non-`dry_run` `ok: true` `pick` (including concurrent `BurstPick`) reports `box`, `task.box_key`, and `selected.box_key` matching the committed live `_fleet_task` row, with pairwise-distinct exclusive boxes (`diagrams` `worker-5`/`worker-11` incident). | `pick-reports-wrong-box` |
| 32 | `large-never-on-small` | A `large` request (`size: "large"`, `est_cores > 4`, or `est_ram_mb > 6000`) never lands on a `small` box (box sizes feature). | `large-picks-small-box` |
| 33 | `small-never-blocks-waiting-large` | A `small` request prefers free `small` boxes over `large` ones and never takes a `large` box while a `large` request is waiting in the queue (box sizes feature). | `small-steals-large-from-waiter` |
| 34 | `per-size-queue-fairness` | Wait queue round-robin fairness operates independently per size (`small` vs `large`), and `boxes.list` `size` + `free_workers_by_size` match probed hardware & SQLite (box sizes feature). | `cross-size-queue-unfair` |
| 35 | `pinned-mismatch-fails-fast` | A pinned `pick`/`run` whose size or requested `est_cores`/`est_ram_mb` exceeds the pinned box's hardware (or targets master) fails immediately with `unsatisfiable: true`, never enters `wait_queue`, and explains the pinned box's size/hardware plainly (`tear` `worker-1` spin incident). | `pinned-mismatch-queues` |
| 36 | `no-waiter-outlives-caller` | Once a queued pick's caller is gone (its call aborted, it withdrew with `cancel_wait`, or its session ended) the waiter is out of `wait_queue` at once and the caller is never handed a lease (#240: a cancelled job's large pick stayed first in the queue). | `abort-keeps-waiter` |
| 37 | `never-blocked-while-free` | After every step, no unexpired queued request still waits while a pick for it would succeed right now; in particular a small request is never held behind a large waiter while a small box is free (#240 head-of-line check). | `drain-head-of-line` |
