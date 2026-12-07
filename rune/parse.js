const MAX_BASELINE_AGE_MS = 120000;

function nonNeg(raw) {
    if (raw == null || raw === "") return undefined;
    const n = Number(raw);
    if (!Number.isFinite(n) || n < 0) return undefined;
    return n;
}

function posInt(raw) {
    const n = nonNeg(raw);
    if (n === undefined || n === 0 || Math.floor(n) !== n) return undefined;
    return n;
}

function pressureOf(raw) {
    if (raw === "1") return "normal";
    if (raw === "2") return "warning";
    if (raw === "4") return "critical";
    return undefined;
}

/**
 * Parses key=value output from PROBE_SCRIPT. Never throws; invalid fields are omitted.
 * @param {string} text
 */
function parseProbe(text) {
    const out = {};
    if (typeof text !== "string" || text.length === 0) return out;
    const lines = text.split(/\r?\n/);
    for (let i = 0; i < lines.length; i++) {
        const line = lines[i];
        const eq = line.indexOf("=");
        if (eq <= 0) continue;
        const key = line.slice(0, eq).trim();
        const val = line.slice(eq + 1).trim();
        if (val === "") continue;
        if (key === "os") out.os = val;
        else if (key === "arch") out.arch = val;
        else if (key === "cores") {
            const c = posInt(val);
            if (c !== undefined) out.cores = c;
        } else if (key === "load1") {
            const n = nonNeg(val);
            if (n !== undefined) out.load1 = n;
        } else if (key === "load5") {
            const n = nonNeg(val);
            if (n !== undefined) out.load5 = n;
        } else if (key === "load15") {
            const n = nonNeg(val);
            if (n !== undefined) out.load15 = n;
        } else if (key === "mem_total") {
            const n = nonNeg(val);
            if (n !== undefined) out.memTotal = n;
        } else if (key === "mem_used") {
            const n = nonNeg(val);
            if (n !== undefined) out.memUsed = n;
        } else if (key === "uptime") {
            const n = nonNeg(val);
            if (n !== undefined) out.uptime = n;
        } else if (key === "cpu_active") {
            const n = nonNeg(val);
            if (n !== undefined) out.cpuActive = n;
        } else if (key === "cpu_total") {
            const n = nonNeg(val);
            if (n !== undefined) out.cpuTotal = n;
        } else if (key === "cpu_percent") {
            const n = nonNeg(val);
            if (n !== undefined) out.cpuPercent = Math.min(100, n);
        } else if (key === "pressure") {
            const p = pressureOf(val);
            if (p !== undefined) out.pressure = p;
        }
    }
    return out;
}

/**
 * Busy share (0-100) between two cumulative Linux /proc/stat tick readings.
 */
function cpuPercent(previous, current) {
    if (!previous || !current) return undefined;
    const dt = current.at - previous.at;
    if (dt < 0 || dt > MAX_BASELINE_AGE_MS) return undefined;
    if (current.total <= previous.total || current.active < previous.active) return undefined;
    const pct = ((current.active - previous.active) / (current.total - previous.total)) * 100;
    if (!Number.isFinite(pct)) return undefined;
    return Math.max(0, Math.min(100, pct));
}

function perCore(sample, cores) {
    if (!sample || typeof sample.load1 !== "number") return undefined;
    const denom = typeof cores === "number" && cores > 0 ? cores : 1;
    return sample.load1 / denom;
}

const DASH = "\u2014";

/** Truncates to `max` characters, appending an ellipsis when clipped. */
function clip(value, max) {
    if (typeof value !== "string" || value.length === 0) return "";
    if (value.length <= max) return value;
    return value.slice(0, max) + "\u2026";
}

/**
 * "large" / "small" for a box row: its explicit size wins, else eight cores and
 * at least 12 GiB of RAM (checked against every shape a snapshot may use).
 */
function boxSizeOf(box) {
    if (!box || typeof box !== "object") return "small";
    if (box.size === "large") return "large";
    if (box.size === "small") return "small";
    const latest = box.latest && typeof box.latest === "object" ? box.latest : {};
    let ramBytes = 0;
    const candidates = [latest.memTotal, latest.mem_total, box.ramBytes, box.ram_bytes];
    for (let i = 0; i < candidates.length; i++) {
        const value = candidates[i];
        if (typeof value === "number" && isFinite(value) && value > 0) {
            ramBytes = value;
            break;
        }
    }
    const cores = typeof box.cores === "number" && isFinite(box.cores) ? box.cores : 0;
    if (cores >= 8 && ramBytes / (1024 * 1024) >= 12000) return "large";
    return "small";
}

/** Compact duration: "42s", "7m", "3h 12m", "2d 5h"; "—" for missing or invalid input. */
function formatDuration(sec) {
    if (sec === null || sec === undefined) return DASH;
    const value = typeof sec === "number" ? sec : Number(sec);
    if (!isFinite(value)) return DASH;
    const total = Math.max(0, Math.floor(value));
    if (total < 60) return total + "s";
    if (total < 3600) return Math.floor(total / 60) + "m";
    if (total < 86400) {
        const hours = Math.floor(total / 3600);
        const minutes = Math.floor((total % 3600) / 60);
        return minutes > 0 ? hours + "h " + minutes + "m" : hours + "h";
    }
    const days = Math.floor(total / 86400);
    const hours = Math.floor((total % 86400) / 3600);
    return hours > 0 ? days + "d " + hours + "h" : days + "d";
}

/** A session id short enough for a row: at most 10 characters plus an ellipsis. */
function shortSessionId(id) {
    if (typeof id !== "string" || id.length === 0) return "";
    if (id.length <= 10) return id;
    return id.slice(0, 10) + "\u2026";
}

function nonEmpty(value) {
    return typeof value === "string" && value.length > 0 ? value : null;
}

function nonNegNumber(value) {
    if (typeof value !== "number" || !isFinite(value) || value < 0) return null;
    return value;
}

function claimId(raw) {
    return nonEmpty(raw.task_id) || nonEmpty(raw.id) || "";
}

function firstNumber(primary, fallback) {
    if (primary !== null && primary !== undefined) return primary;
    if (fallback !== null && fallback !== undefined) return fallback;
    return null;
}

/**
 * Normalizes a snapshot box's claims (falling back to its raw active tasks) into
 * the flat shape the dialog draws. `active_tasks` fills in a missing
 * `created_at_ms`, which lets a claim's age be computed from its record.
 */
function normalizeClaims(rawBox, nowMs) {
    const box = rawBox && typeof rawBox === "object" ? rawBox : {};
    const atMs = typeof nowMs === "number" && isFinite(nowMs) ? nowMs : Date.now();
    const tasks = Array.isArray(box.active_tasks) ? box.active_tasks : [];
    const taskById = {};
    for (let i = 0; i < tasks.length; i++) {
        const task = tasks[i];
        if (!task || typeof task !== "object") continue;
        const id = claimId(task);
        if (id && !taskById[id]) taskById[id] = task;
    }
    const source = Array.isArray(box.claims) && box.claims.length > 0 ? box.claims : tasks;
    const out = [];
    for (let i = 0; i < source.length; i++) {
        const raw = source[i];
        if (!raw || typeof raw !== "object") continue;
        const taskId = claimId(raw);
        const task = taskId ? taskById[taskId] : null;
        const createdMs = firstNumber(nonNegNumber(raw.created_at_ms), task && nonNegNumber(task.created_at_ms));
        const heartbeatMs = firstNumber(nonNegNumber(raw.heartbeat_at_ms), task && nonNegNumber(task.heartbeat_at_ms));

        let claimedSec = nonNegNumber(raw.claimed_sec);
        if (claimedSec === null && createdMs !== null) {
            claimedSec = Math.max(0, Math.floor((atMs - createdMs) / 1000));
        }
        let idleSec = nonNegNumber(raw.idle_sec);
        if (idleSec === null) {
            const since = Math.max(
                heartbeatMs !== null ? heartbeatMs : 0,
                createdMs !== null ? createdMs : 0,
            );
            idleSec = since > 0 ? Math.max(0, Math.floor((atMs - since) / 1000)) : null;
        }

        const ownerSession = nonEmpty(raw.owner_session);
        const ownerTitle = nonEmpty(raw.owner_session_title);
        const ownerLabel = ownerTitle || shortSessionId(ownerSession) || DASH;
        const kind = nonEmpty(raw.kind);
        const title = nonEmpty(raw.title) || taskId;
        out.push({
            taskId,
            title: title || DASH,
            kind,
            mode: nonEmpty(raw.mode) || "exclusive",
            status: nonEmpty(raw.status) || "",
            ownerSession,
            ownerTitle,
            ownerLabel,
            claimedSec: claimedSec === null ? null : Math.floor(claimedSec),
            idleSec: idleSec === null ? null : Math.floor(idleSec),
            hung: raw.hung === true || (task ? task.hung_since_ms != null : false),
            hungReason: nonEmpty(raw.hung_reason) || (task ? nonEmpty(task.hung_reason) : null),
            isLong: raw.is_long === true,
        });
    }
    return out;
}

/**
 * Fleet-wide counters for the summary line. Free capacity prefers the server's
 * own `free_workers_by_size`; otherwise it counts idle online active workers.
 */
function summarizeFleet(rows, meta) {
    const list = Array.isArray(rows) ? rows : [];
    const info = meta && typeof meta === "object" ? meta : {};
    let freeSmall = 0;
    let freeLarge = 0;
    let onlineCount = 0;
    let workerCount = 0;
    let claimedCount = 0;
    let claimTotal = 0;
    const freeBySize = info.freeBySize && typeof info.freeBySize === "object" ? info.freeBySize : null;
    const hasFreeBySize = freeBySize !== null && (
        typeof freeBySize.small === "number" || typeof freeBySize.large === "number"
    );

    for (let i = 0; i < list.length; i++) {
        const row = list[i];
        if (!row || typeof row !== "object") continue;
        if (row.status === "online") onlineCount += 1;
        if (row.isMaster) continue;
        workerCount += 1;
        const claims = Array.isArray(row.claims) ? row.claims : [];
        if (claims.length > 0) {
            claimedCount += 1;
            claimTotal += claims.length;
        }
        if (!hasFreeBySize && row.status === "online" && row.state === "active" && !row.needsClean && claims.length === 0) {
            if (boxSizeOf(row) === "large") freeLarge += 1;
            else freeSmall += 1;
        }
    }
    if (hasFreeBySize) {
        if (typeof freeBySize.small === "number" && isFinite(freeBySize.small)) freeSmall = freeBySize.small;
        if (typeof freeBySize.large === "number" && isFinite(freeBySize.large)) freeLarge = freeBySize.large;
    }
    return {
        freeSmall,
        freeLarge,
        claimedCount,
        claimTotal,
        waitQueueLen: typeof info.waitQueueLen === "number" && isFinite(info.waitQueueLen) ? info.waitQueueLen : 0,
        onlineCount,
        workerCount,
        pollStalled: info.pollStalled === true,
        pollStallReason: nonEmpty(info.pollStallReason),
    };
}

/** One compact line for an unexpanded claimed row: what, who, and how long. */
function claimInlineSummary(claim) {
    if (!claim || typeof claim !== "object") return DASH;
    const title = clip(nonEmpty(claim.title) || nonEmpty(claim.taskId) || DASH, 64);
    const owner = clip(nonEmpty(claim.ownerLabel) || DASH, 40);
    const parts = [title, owner, nonEmpty(claim.mode) || "exclusive"];
    if (nonEmpty(claim.kind)) parts.push(clip(claim.kind, 16));
    parts.push("claimed " + formatDuration(claim.claimedSec) + " (idle " + formatDuration(claim.idleSec) + ")");
    if (claim.hung) parts.push("HUNG");
    return parts.join(" \u00b7 ");
}

module.exports = {
    MAX_BASELINE_AGE_MS,
    parseProbe,
    cpuPercent,
    perCore,
    boxSizeOf,
    formatDuration,
    shortSessionId,
    normalizeClaims,
    summarizeFleet,
    claimInlineSummary,
};
