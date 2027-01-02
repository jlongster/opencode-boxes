/**
 * Plain JSON-Schema definition of the `boxes` RPC.
 *
 * OpenCode's `Rpc.define` returns this object as-is, so the plugin must not depend on
 * `@opencode/plugin` or `effect` at runtime: the published binary does not provide them to
 * external local plugins. Inputs are validated by the host against these schemas; outputs are
 * deliberately permissive (the daemon-side rows are plain JSON already).
 */

const BOX_TRANSPORTS = ["paired", "ssh", "local"] as const
const BOX_ROLES = ["worker", "monitor", "master"] as const
const BOX_STATES = ["active", "draining", "disabled", "retired"] as const
const TASK_MODES = ["exclusive", "readonly"] as const
const RELEASE_STATUSES = ["done", "failed", "cancelled"] as const

export const BoxesRpc = {
  id: "boxes",
  methods: {
    snapshot: {
      input: {
        type: "object",
        properties: {
          history_limit: { type: "number", description: "Load samples to include per box (default 240)." },
          stats_window_hours: {
            type: "number",
            description: "Lookback window in hours for queue wait and claim/idle sizing stats (default 24, max 168, 0 for live only).",
          },
        },
        additionalProperties: false,
      },
      output: { type: "object" },
    },

    register: {
      input: {
        type: "object",
        properties: {
          key: { type: "string", description: "Stable box key, e.g. \"mac\" or a tailnet hostname." },
          name: { type: "string" },
          transport: { type: "string", enum: BOX_TRANSPORTS },
          address: { type: "string", description: "SSH target or paired machine id." },
          role: { type: "string", enum: BOX_ROLES },
          state: { type: "string", enum: BOX_STATES },
          os: { type: "string" },
          arch: { type: "string" },
          cores: { type: "number" },
          ram_mb: { type: "number", description: "Total RAM in MiB (converted to bytes)." },
          max_slots: { type: "number" },
          load_ceiling: { type: "number" },
          tags: { type: "array", items: { type: "string" } },
          scan_roots: { type: "array", items: { type: "string" } },
          notes: { type: "string" },
          gc_enabled: { type: ["boolean", "null"], description: "Enable managed worktree GC; null uses the OS default." },
        },
        required: ["key", "transport"],
        additionalProperties: false,
      },
      output: { type: "object" },
    },

    remove: {
      input: {
        type: "object",
        properties: { key: { type: "string" } },
        required: ["key"],
        additionalProperties: false,
      },
      output: { type: "object" },
    },

    pick: {
      input: {
        type: "object",
        properties: {
          title: { type: "string" },
          kind: { type: "string" },
          repos: {
            type: "array",
            items: {
              type: "object",
              properties: {
                repo: { type: "string", description: "owner/repo slug or git URL." },
                commit: { type: "string" },
                branch: { type: "string" },
                mode: { type: "string", enum: TASK_MODES },
                weight: { type: "number" },
              },
              required: ["repo"],
              additionalProperties: false,
            },
          },
          mode: { type: "string", enum: TASK_MODES },
          est_ram_mb: { type: "number" },
          est_cores: { type: "number" },
          size: {
            type: "string",
            enum: ["small", "large"],
            description:
              "Required box size. Default \"small\" (4 vCPU, 8 GB): agent edits, light tests, docs, single renders. " +
              "Ask for \"large\" (8 vCPU, 16 GB; also inferred when est_cores > 4 or est_ram_mb > 6000): Rust/cargo " +
              "and Swift builds, Tear campaigns, database (mysqld/clickhouse) validations, big browser/screenshot " +
              "batches, anything needing more than 4 cores or 6 GB RAM.",
          },
          os: { type: "string" },
          arch: { type: "string" },
          tags: { type: "array", items: { type: "string" } },
          need_paired: { type: "boolean" },
          box: { type: "string", description: "Pin to a worker box key; the master is still refused." },
          grace_sec: {
            type: "number",
            description:
              "Grace window in seconds between commands after the last shell exits (default 900). " +
              "Safety net only; still call boxes.release explicitly when the workflow ends.",
          },
          claim_key: { type: "string" },
          dry_run: { type: "boolean" },
          est_duration_min: {
            type: "number",
            description: "Expected duration in minutes; 15 or more counts as long and respects reserved capacity.",
          },
          long: { type: "boolean", description: "Explicit long/short override for reserved capacity." },
          queue: {
            type: "boolean",
            description: "Wait in the fair queue instead of failing when no box is free (5 minutes by default).",
          },
          queue_wait_ms: {
            type: "number",
            description: "Queue wait in ms (default 300000 with queue, max 1800000).",
          },
          wait_ms: {
            type: "number",
            description: "Alias for queue_wait_ms on pick (boxes.run uses wait_ms for the command-exit wait).",
          },
          wait_id: {
            type: "string",
            description:
              "Resume an existing wait ticket (from a retryable broker-stopped result) with the same placement " +
              "parameters; fails without claiming or enqueueing fresh if the ticket is no longer active.",
          },
        },
        additionalProperties: false,
      },
      output: { type: "object" },
    },

    run: {
      input: {
        type: "object",
        properties: {
          command: { type: "string", description: "Shell command to run on the picked worker box." },
          title: { type: "string" },
          kind: { type: "string" },
          repos: {
            type: "array",
            items: {
              type: "object",
              properties: {
                repo: { type: "string", description: "owner/repo slug or git URL." },
                commit: { type: "string" },
                branch: { type: "string" },
                mode: { type: "string", enum: TASK_MODES },
                weight: { type: "number" },
              },
              required: ["repo"],
              additionalProperties: false,
            },
          },
          mode: { type: "string", enum: TASK_MODES },
          est_ram_mb: { type: "number" },
          est_cores: { type: "number" },
          size: {
            type: "string",
            enum: ["small", "large"],
            description:
              "Required box size. Default \"small\" (4 vCPU, 8 GB): agent edits, light tests, docs, single renders. " +
              "Ask for \"large\" (8 vCPU, 16 GB; also inferred when est_cores > 4 or est_ram_mb > 6000): Rust/cargo " +
              "and Swift builds, Tear campaigns, database (mysqld/clickhouse) validations, big browser/screenshot " +
              "batches, anything needing more than 4 cores or 6 GB RAM.",
          },
          os: { type: "string" },
          arch: { type: "string" },
          tags: { type: "array", items: { type: "string" } },
          box: { type: "string", description: "Pin to a worker box key; the master is still refused." },
          workdir: { type: "string", description: "Working directory on the worker box (defaults to a matched checkout or ~)." },
          wait_ms: { type: "number", description: "Wait up to this many ms for short commands (default 5000, 0 = background, max 60000)." },
          grace_sec: {
            type: "number",
            description: "Optional grace window override in seconds (boxes.run releases immediately on exit).",
          },
          claim_key: { type: "string" },
          est_duration_min: {
            type: "number",
            description: "Expected duration in minutes; 15 or more counts as long and respects reserved capacity.",
          },
          long: { type: "boolean", description: "Explicit long/short override for reserved capacity." },
          queue: {
            type: "boolean",
            description: "Wait in the fair queue instead of failing when no box is free (5 minutes by default).",
          },
          queue_wait_ms: {
            type: "number",
            description: "Queue wait in ms (default 300000 with queue, max 1800000).",
          },
          wait_id: {
            type: "string",
            description:
              "Resume an existing wait ticket (from a retryable broker-stopped result) with the same placement " +
              "parameters; fails without claiming or enqueueing fresh if the ticket is no longer active.",
          },
        },
        required: ["command"],
        additionalProperties: false,
      },
      output: { type: "object" },
    },

    release: {
      input: {
        type: "object",
        properties: {
          task_id: { type: "string", description: "Task id to release, or a queued wait id (wait_…) to withdraw." },
          status: { type: "string", enum: RELEASE_STATUSES },
          error: { type: ["string", "null"] },
        },
        required: ["task_id"],
        additionalProperties: false,
      },
      output: { type: "object" },
    },

    cancel_wait: {
      input: {
        type: "object",
        properties: {
          id: { type: "string", description: "Wait id from boxes.list wait_queue[].id or a pick's wait_id." },
          claim_key: { type: "string", description: "Withdraw the queued pick that carries this claim_key." },
          session_id: { type: "string", description: "Withdraw every queued wait this session owns." },
        },
        additionalProperties: false,
      },
      output: { type: "object" },
    },

    drain: {
      input: {
        type: "object",
        properties: {
          key: { type: "string" },
          state: { type: "string", enum: BOX_STATES },
        },
        required: ["key", "state"],
        additionalProperties: false,
      },
      output: { type: "object" },
    },

    repos: {
      input: {
        type: "object",
        properties: {
          box: { type: "string", description: "Only this box key (or name)." },
          repo: { type: "string", description: "Only checkouts whose slug contains this text." },
        },
        additionalProperties: false,
      },
      output: { type: "object" },
    },

    refresh: {
      input: {
        type: "object",
        properties: {
          box: { type: "string", description: "Only probe this box key." },
          repos: { type: "boolean", description: "Also run the git checkout probe." },
          target_path: { type: "string", description: "Scan only this directory for checkouts." },
        },
        additionalProperties: false,
      },
      output: { type: "object" },
    },

    clean: {
      input: {
        type: "object",
        properties: {
          box: { type: "string", description: "Only clean this box key (the master is still refused)." },
          repo: { type: "string", description: "Only clean worktrees for this repo." },
          older_than_hours: { type: "number", description: "Grace age for cold worktrees in hours." },
          force: { type: "boolean", description: "Ignore the grace period (never active locks or processes)." },
          dry_run: { type: "boolean", description: "Preview the plan; defaults to true." },
        },
        additionalProperties: false,
      },
      output: { type: "object" },
    },
  },
  events: {
    changed: {
      schema: {
        type: "object",
        properties: {
          at_ms: { type: "number" },
          boxes: { type: "number" },
          active_tasks: { type: "number" },
        },
        required: ["at_ms", "boxes", "active_tasks"],
        additionalProperties: false,
      },
    },
  },
} as const
