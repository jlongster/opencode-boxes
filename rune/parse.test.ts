import { describe, expect, test } from "bun:test"

const parse = require("./parse.js")
const { boxSizeOf, claimInlineSummary, formatDuration, normalizeClaims, shortSessionId, summarizeFleet } = parse

const GIB = 1024 * 1024 * 1024

describe("boxSizeOf", () => {
  test("an explicit size wins", () => {
    expect(boxSizeOf({ size: "large", cores: 2 })).toBe("large")
    expect(boxSizeOf({ size: "small", cores: 32, ramBytes: 64 * GIB })).toBe("small")
  })

  test("derives from eight cores and 12 GiB", () => {
    expect(boxSizeOf({ cores: 4, ramBytes: 8 * GIB })).toBe("small")
    expect(boxSizeOf({ cores: 4, ramBytes: 16 * GIB })).toBe("small")
    expect(boxSizeOf({ cores: 8, ramBytes: 16 * GIB })).toBe("large")
  })

  test("reads every RAM shape", () => {
    expect(boxSizeOf({ cores: 8, latest: { mem_total: 16 * GIB } })).toBe("large")
    expect(boxSizeOf({ cores: 8, latest: { memTotal: 16 * GIB } })).toBe("large")
    expect(boxSizeOf({ cores: 8, ram_bytes: 16 * GIB })).toBe("large")
  })

  test("unprobed boxes are small", () => {
    expect(boxSizeOf({ cores: 8 })).toBe("small")
    expect(boxSizeOf({})).toBe("small")
  })
})

describe("formatDuration", () => {
  test("picks the compact unit", () => {
    expect(formatDuration(42)).toBe("42s")
    expect(formatDuration(60)).toBe("1m")
    expect(formatDuration(3599)).toBe("59m")
    expect(formatDuration(3600)).toBe("1h")
    expect(formatDuration(3660)).toBe("1h 1m")
    expect(formatDuration(86400)).toBe("1d")
    expect(formatDuration(90000)).toBe("1d 1h")
  })

  test("invalid input is a dash", () => {
    expect(formatDuration(null)).toBe("\u2014")
    expect(formatDuration(undefined)).toBe("\u2014")
    expect(formatDuration(NaN)).toBe("\u2014")
    expect(formatDuration("nope")).toBe("\u2014")
  })
})

describe("shortSessionId", () => {
  test("keeps short ids and clips long ones", () => {
    expect(shortSessionId("ses_abc")).toBe("ses_abc")
    expect(shortSessionId("ses_abcdefghijklmnop")).toBe("ses_abcdef\u2026")
    expect(shortSessionId("")).toBe("")
    expect(shortSessionId(null)).toBe("")
  })
})

const NOW = 1_700_000_000_000

describe("normalizeClaims", () => {
  test("prefers claims over active tasks", () => {
    const claims = normalizeClaims(
      {
        claims: [
          {
            task_id: "t1",
            title: "Fix the build",
            kind: "fuzz",
            mode: "shared",
            status: "running",
            owner_session: "ses_owner",
            owner_session_title: "Alice",
            claimed_sec: 120,
            idle_sec: 30,
            hung: true,
            hung_reason: "no output",
            is_long: true,
          },
        ],
        active_tasks: [{ id: "t2", title: "other", created_at_ms: NOW - 5_000 }],
      },
      NOW,
    )
    expect(claims).toHaveLength(1)
    expect(claims[0]).toMatchObject({
      taskId: "t1",
      title: "Fix the build",
      kind: "fuzz",
      mode: "shared",
      status: "running",
      ownerSession: "ses_owner",
      ownerTitle: "Alice",
      ownerLabel: "Alice",
      claimedSec: 120,
      idleSec: 30,
      hung: true,
      hungReason: "no output",
      isLong: true,
    })
  })

  test("fills a missing created_at_ms from the matching active task", () => {
    const claims = normalizeClaims(
      {
        claims: [{ task_id: "t1", title: "do work", mode: "exclusive", owner_session: "ses_x" }],
        active_tasks: [
          { id: "t1", title: "do work", created_at_ms: NOW - 90_000, heartbeat_at_ms: NOW - 5_000 },
        ],
      },
      NOW,
    )
    expect(claims[0].claimedSec).toBe(90)
    expect(claims[0].idleSec).toBe(5)
  })

  test("falls back to active tasks alone", () => {
    const claims = normalizeClaims(
      {
        active_tasks: [
          {
            id: "t7",
            title: "",
            mode: "exclusive",
            status: "running",
            owner_session: "ses_abcdefghijklmnop",
            created_at_ms: NOW - 10_000,
            heartbeat_at_ms: NOW - 2_000,
            hung_since_ms: NOW - 1_000,
            hung_reason: "quiet",
          },
        ],
      },
      NOW,
    )
    expect(claims).toHaveLength(1)
    expect(claims[0]).toMatchObject({
      taskId: "t7",
      title: "t7",
      ownerSession: "ses_abcdefghijklmnop",
      ownerTitle: null,
      ownerLabel: "ses_abcdef\u2026",
      claimedSec: 10,
      idleSec: 2,
      hung: true,
      hungReason: "quiet",
    })
  })

  test("an empty box has no claims", () => {
    expect(normalizeClaims({}, NOW)).toEqual([])
    expect(normalizeClaims(null, NOW)).toEqual([])
  })
})

describe("summarizeFleet", () => {
  const rows = [
    { isMaster: true, status: "online", state: "active", claims: [] },
    { isMaster: false, status: "online", state: "active", needsClean: false, claims: [] },
    {
      isMaster: false,
      status: "online",
      state: "active",
      needsClean: false,
      claims: [{ taskId: "a" }, { taskId: "b" }],
    },
    { isMaster: false, status: "offline", state: "active", needsClean: false, claims: [] },
  ]

  test("prefers the server's free_workers_by_size and wait queue", () => {
    const summary = summarizeFleet(rows, {
      freeBySize: { small: 3, large: 2 },
      waitQueueLen: 4,
      pollStalled: true,
      pollStallReason: "last poll 60s ago",
    })
    expect(summary.freeSmall).toBe(3)
    expect(summary.freeLarge).toBe(2)
    expect(summary.claimedCount).toBe(1)
    expect(summary.claimTotal).toBe(2)
    expect(summary.waitQueueLen).toBe(4)
    expect(summary.workerCount).toBe(3)
    expect(summary.pollStalled).toBe(true)
    expect(summary.pollStallReason).toBe("last poll 60s ago")
  })

  test("falls back to counting idle online workers", () => {
    const fallbackRows = [
      { isMaster: true, status: "online", state: "active", claims: [] },
      { isMaster: false, status: "online", state: "active", needsClean: false, claims: [], size: "small" },
      { isMaster: false, status: "online", state: "active", needsClean: false, claims: [], size: "large" },
      { isMaster: false, status: "online", state: "active", needsClean: false, claims: [], size: "large" },
      { isMaster: false, status: "online", state: "active", needsClean: true, claims: [], size: "large" },
      { isMaster: false, status: "offline", state: "active", needsClean: false, claims: [], size: "large" },
    ]
    const summary = summarizeFleet(fallbackRows, {})
    expect(summary.freeSmall).toBe(1)
    expect(summary.freeLarge).toBe(2)
    expect(summary.claimedCount).toBe(0)
    expect(summary.waitQueueLen).toBe(0)
    expect(summary.pollStalled).toBe(false)
  })

  test("tolerates missing meta", () => {
    const summary = summarizeFleet(undefined, undefined)
    expect(summary).toMatchObject({ freeSmall: 0, freeLarge: 0, claimedCount: 0, waitQueueLen: 0 })
  })
})

describe("claimInlineSummary", () => {
  const base = {
    taskId: "t1",
    title: "Fix the build",
    mode: "exclusive",
    ownerLabel: "Alice",
    claimedSec: 120,
    idleSec: 10,
    hung: false,
  }

  test("compact claim line", () => {
    expect(claimInlineSummary(base)).toBe("Fix the build \u00b7 Alice \u00b7 exclusive \u00b7 claimed 2m (idle 10s)")
  })

  test("includes the task kind", () => {
    expect(claimInlineSummary({ ...base, kind: "fuzz" })).toBe(
      "Fix the build \u00b7 Alice \u00b7 exclusive \u00b7 fuzz \u00b7 claimed 2m (idle 10s)",
    )
  })

  test("flags a hung claim", () => {
    expect(claimInlineSummary({ ...base, hung: true })).toBe(
      "Fix the build \u00b7 Alice \u00b7 exclusive \u00b7 claimed 2m (idle 10s) \u00b7 HUNG",
    )
  })
})
