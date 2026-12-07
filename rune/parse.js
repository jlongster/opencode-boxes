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

module.exports = { MAX_BASELINE_AGE_MS, parseProbe, cpuPercent, perCore };
