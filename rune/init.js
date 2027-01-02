const plugin = require("@opencode/plugin");
const ui = require("@opencode/ui");
const { PROBE_SCRIPT } = require("./probe");
const {
    parseProbe,
    cpuPercent,
    perCore,
    boxSizeOf,
    normalizeClaims,
    summarizeFleet,
    claimInlineSummary,
    formatDuration,
    shortSessionId,
    normalizePairedMachines,
    isNotFoundResponse,
} = require("./parse");
const { WIDTH: GRAPH_WIDTH, HEIGHT: GRAPH_HEIGHT, createSparklineCache } = require("./sparkline");

const POLL_INTERVAL_SEC = 15;
const POLL_INTERVAL_MS = POLL_INTERVAL_SEC * 1000;
const HISTORY_LIMIT = 240; // 1 hour at 15s
const SPAN_MS = HISTORY_LIMIT * POLL_INTERVAL_MS;
const SHELL_POLL_SEC = 0.15;
const SHELL_TIMEOUT_MS = 10000;
const LIST_TIMEOUT_SEC = 10;
const OLD_SERVER_ERROR = "This server can't run commands on machines yet.";

const RPC_SNAPSHOT = "/api/rpc/boxes/snapshot";
const RPC_REFRESH = "/api/rpc/boxes/refresh";
const RPC_RELEASE = "/api/rpc/boxes/release";
const RPC_DRAIN = "/api/rpc/boxes/drain";
const RPC_CHANGED_EVENT = "rpc.boxes.changed";

const GIB = 1024 * 1024 * 1024;
const MAX_DETAIL_TASKS = 8;
const MAX_DETAIL_REPOS = 12;
const SUBTITLE_TEXT = Object.freeze({
    size: 11,
    weight: "regular",
    lineHeight: 14,
    color: "text-faint",
    truncate: true,
});
const QUIET_TEXT = Object.freeze({ size: 11, weight: "regular", lineHeight: 16, color: "text-faint" });
const MUTED_TEXT = Object.freeze({ size: 12, weight: "regular", lineHeight: 16, color: "text-muted" });

const HEADER_LINE = Object.freeze({ w: "full", h: 0.5, fill: "border-strong" });
const ROW_LINE = Object.freeze({ w: "full", h: 0.5, fill: "border-weak" });
const COL_HEAD_TEXT = Object.freeze({ size: 12, weight: "regular", lineHeight: 16, color: "text-muted" });
const NOW_TEXT = Object.freeze({
    size: 14,
    weight: "regular",
    lineHeight: 20,
    tracking: -0.4,
    mono: true,
    tabular: true,
    color: "text-base",
    textAlign: "end",
});

function statusLabel(status) {
    if (status === "unpaired") return "Unpaired";
    if (status === "incompatible") return "Incompatible";
    if (status === "draining") return "Draining";
    if (status === "disabled") return "Disabled";
    if (status === "stale") return "Stale";
    return "Offline";
}

/** A box that reports a live sample right now: only these rows draw a sparkline and load. */
function isUp(status) {
    return status === "online";
}

function errorMessage(res, fallback) {
    if (res && res.json && typeof res.json.message === "string" && res.json.message.length > 0) {
        return res.json.message;
    }
    if (res && typeof res.error === "string" && res.error.length > 0) {
        return res.error;
    }
    return fallback;
}

function shortError(msg, isMachine) {
    if (isMachine && typeof msg === "string" && msg.indexOf("failed to spawn") !== -1) {
        return OLD_SERVER_ERROR;
    }
    return msg || "Probe failed";
}

function gibText(bytes) {
    if (typeof bytes !== "number" || !isFinite(bytes) || bytes < 0) return null;
    return (bytes / GIB).toFixed(1);
}

/** "8.4/15.6 GiB free", or "8.4 GiB free" when the total is unknown. */
function freeRamText(m) {
    const latest = m.latest;
    if (!latest || typeof latest.memAvail !== "number" || !isFinite(latest.memAvail)) return null;
    const avail = gibText(latest.memAvail);
    if (avail === null) return null;
    let total = latest.memTotal;
    if (typeof total !== "number" || !isFinite(total) || total <= 0) total = m.ramBytes;
    const totalText = gibText(total);
    if (totalText === null) return avail + " GiB free";
    return avail + "/" + totalText + " GiB free";
}

/** The quiet second line under a machine's name, drawn only for SQLite-backed rows. */
function subtitleFor(m) {
    if (!m.rpcBacked) return null;
    const parts = [];
    if (m.isMaster) {
        parts.push("control plane");
        parts.push("never assigned");
    } else {
        const repos = Array.isArray(m.checkouts) ? m.checkouts.length : 0;
        if (repos > 0) parts.push(repos + (repos === 1 ? " repo" : " repos"));
    }
    const ram = freeRamText(m);
    if (ram) parts.push(ram);
    if (parts.length === 0) return null;
    const text = parts.join(" \u00b7 ");
    if (!m.isMaster && m.state === "draining") return "draining \u00b7 " + text;
    return text;
}

/** Maps a server plugin LoadSample onto the client row sample. */
function mapSample(raw) {
    if (!raw || typeof raw !== "object") return undefined;
    /** @type {{ at: number, load1?: number, load5?: number, load15?: number, cpu?: number, memUsed?: number, memTotal?: number, memAvail?: number, pressure?: string }} */
    const out = { at: 0 };
    if (typeof raw.at_ms === "number") out.at = raw.at_ms;
    else if (typeof raw.at === "number") out.at = raw.at;
    else out.at = Date.now();
    if (typeof raw.load1 === "number") out.load1 = raw.load1;
    if (typeof raw.load5 === "number") out.load5 = raw.load5;
    if (typeof raw.load15 === "number") out.load15 = raw.load15;
    if (typeof raw.cpu_pct === "number") out.cpu = raw.cpu_pct;
    else if (typeof raw.cpu === "number") out.cpu = raw.cpu;
    if (typeof raw.mem_used === "number") out.memUsed = raw.mem_used;
    else if (typeof raw.memUsed === "number") out.memUsed = raw.memUsed;
    if (typeof raw.mem_total === "number") out.memTotal = raw.mem_total;
    else if (typeof raw.memTotal === "number") out.memTotal = raw.memTotal;
    if (typeof raw.mem_avail === "number") out.memAvail = raw.mem_avail;
    else if (typeof raw.memAvail === "number") out.memAvail = raw.memAvail;
    if (raw.pressure === "normal" || raw.pressure === "warning" || raw.pressure === "critical") {
        out.pressure = raw.pressure;
    }
    return out;
}

/** @param {any} list */
function mapHistory(list) {
    /** @type {any[]} */
    const out = [];
    if (!Array.isArray(list)) return out;
    for (let i = 0; i < list.length; i++) {
        const mapped = mapSample(list[i]);
        if (mapped) out.push(mapped);
    }
    if (out.length > HISTORY_LIMIT) out.splice(0, out.length - HISTORY_LIMIT);
    return out;
}

function dashedLegend() {
    const dashes = [];
    for (let i = 0; i < 4; i++) {
        dashes.push(ui.box({ key: "d" + i, w: 3, h: 1, fill: "border-strong" }));
    }
    return ui.row({ gap: 2, align: "center" }, dashes);
}

module.exports = plugin.defineWindow((ctx) => {
    const Server = ctx.GetService("Server");
    const Servers = ctx.GetService("Servers");
    const Dialog = ctx.GetService("Dialog");
    const Images = ctx.GetService("Images");
    const Theme = ctx.GetService("Theme");

    const changed = ctx.CreateSignal();
    const sparklines = createSparklineCache(Images);

    let disposed = false;
    let themeVersion = 0;
    let activePolls = 0;
    let pollBusy = false;
    let pollAgain = false;
    /** One-shot: poll SQLite-backed servers once even if the dialog is closed (a change arrived). */
    let pollForced = false;
    let lastPollAt = null;
    /** @type {string | null} */
    let selectedServerKey = null;
    /** @type {string | null} */
    let expandedKey = null;
    /** @type {Record<string, string>} */
    let serverHostnames = {};
    /** @type {Record<string, boolean>} */
    let rpcBacked = {};
    /** @type {any[]} */
    let machines = [];
    /** @type {Record<string, any>} */
    let machineByKey = {};
    /** @type {Record<string, any>} */
    let serverMeta = {};
    /** @type {Record<string, any[]>} */
    let history = {};
    /** @type {Record<string, { at: number, active: number, total: number }>} */
    let baselines = {};
    /** @type {Record<string, boolean>} */
    const inFlight = {};
    let loopHandle = null;

    function isTunnelName(name) {
        return typeof name === "string" && name.indexOf(".opentunnel.xyz") !== -1;
    }

    function serverDisplayName(srv) {
        const raw = srv.name || srv.key;
        const host = serverHostnames[srv.key];
        if (host && (!srv.name || isTunnelName(raw) || raw.indexOf("://") !== -1)) {
            return host;
        }
        return raw;
    }

    function resolveSelectedServer(allServers) {
        if (!allServers || allServers.length === 0) return null;
        if (selectedServerKey) {
            for (let i = 0; i < allServers.length; i++) {
                if (allServers[i] && allServers[i].key === selectedServerKey) return selectedServerKey;
            }
        }
        const cur = Servers.Current();
        if (cur) {
            for (let i = 0; i < allServers.length; i++) {
                if (allServers[i] && allServers[i].key === cur) return cur;
            }
        }
        for (let i = 0; i < allServers.length; i++) {
            if (allServers[i] && allServers[i].state === "ready") return allServers[i].key;
        }
        return allServers[0] ? allServers[0].key : null;
    }

    /** The samples a row draws: the SQLite snapshot's history, or the direct probe's. */
    function samplesOf(m) {
        if (m && m.rpcBacked && Array.isArray(m.history)) return m.history;
        return history[m.key] || [];
    }

    function slimMachine(m) {
        if (!m || !m.rpcBacked) return m;
        const copy = Object.assign({}, m);
        delete copy.history;
        return copy;
    }

    ctx.BindHotState(
        () => ({
            machines: machines.map(slimMachine),
            history,
            baselines,
            lastPollAt,
            selectedServerKey,
            serverHostnames,
            serverMeta,
        }),
        (saved) => {
            if (!saved || typeof saved !== "object") return;
            if (Array.isArray(saved.machines)) {
                machines = saved.machines;
                machineByKey = {};
                for (let i = 0; i < machines.length; i++) {
                    machineByKey[machines[i].key] = machines[i];
                }
            }
            if (saved.history && typeof saved.history === "object") history = saved.history;
            if (saved.baselines && typeof saved.baselines === "object") baselines = saved.baselines;
            if (typeof saved.lastPollAt === "number") lastPollAt = saved.lastPollAt;
            if (typeof saved.selectedServerKey === "string") selectedServerKey = saved.selectedServerKey;
            if (saved.serverHostnames && typeof saved.serverHostnames === "object") {
                serverHostnames = saved.serverHostnames;
            }
            if (saved.serverMeta && typeof saved.serverMeta === "object") {
                serverMeta = saved.serverMeta;
            }
            changed.Fire();
        },
    );

    Theme.Changed.Connect(() => {
        themeVersion += 1;
        changed.Fire();
    });

    function alive() {
        return !disposed && !task.signal.aborted;
    }

    function updateMachine(key, patch) {
        const prev = machineByKey[key];
        if (!prev) return;
        const next = Object.assign({}, prev, patch);
        machineByKey[key] = next;
        for (let i = 0; i < machines.length; i++) {
            if (machines[i].key === key) {
                machines[i] = next;
                break;
            }
        }
    }

    async function rpcPost(serverKey, path, body) {
        const res = await Server.RequestAsync("POST", path, { input: body }, { server: serverKey });
        if (!res.ok) throw new Error(errorMessage(res, "HTTP " + res.status));
        if (res.json && typeof res.json === "object") {
            if (res.json.output !== undefined) return res.json.output;
            if (res.json.data !== undefined) return res.json.data;
        }
        return res.json;
    }

    /**
     * Reads the server plugin's persisted SQLite snapshot. Returns null when the read fails;
     * only a 404 (the endpoint does not exist on that server) marks it as not RPC-backed, so a
     * transient network error or 500 keeps the server on the SQLite path with its last rows.
     */
    async function fetchSnapshot(srv) {
        let res;
        try {
            res = await Server.RequestAsync(
                "POST",
                RPC_SNAPSHOT,
                { input: { history_limit: HISTORY_LIMIT } },
                { server: srv.key },
            );
        } catch (_err) {
            // No response at all: transient, so never demote a server that already speaks RPC.
            if (rpcBacked[srv.key] !== true) rpcBacked[srv.key] = false;
            return null;
        }
        if (!res || !res.ok) {
            if (res && res.status === 404) {
                rpcBacked[srv.key] = false;
            } else if (rpcBacked[srv.key] !== true) {
                rpcBacked[srv.key] = false;
            }
            return null;
        }
        let snap = res.json;
        if (snap && typeof snap === "object" && snap.output && typeof snap.output === "object") snap = snap.output;
        if (snap && typeof snap === "object" && snap.data && typeof snap.data === "object") snap = snap.data;
        if (!snap || !Array.isArray(snap.boxes)) {
            if (rpcBacked[srv.key] !== true) rpcBacked[srv.key] = false;
            return null;
        }
        rpcBacked[srv.key] = true;
        return snap;
    }

    /** Converts one FleetSnapshot into the dialog's row model. */
    function rpcRows(srv, snap) {
        if (typeof snap.server_hostname === "string" && snap.server_hostname.length > 0) {
            serverHostnames[srv.key] = snap.server_hostname;
        }
        const displayName = serverDisplayName(srv);
        serverMeta[srv.key] = {
            freeBySize: snap.free_workers_by_size,
            waitQueueLen: Array.isArray(snap.wait_queue) ? snap.wait_queue.length : 0,
            waitQueue: Array.isArray(snap.wait_queue) ? snap.wait_queue : [],
            pollStalled: Boolean(snap.poll_stalled),
            pollStallReason: snap.poll_stall_reason || null,
            generatedAtMs: snap.generated_at_ms,
        };
        const rows = [];
        const boxes = snap.boxes;
        for (let i = 0; i < boxes.length; i++) {
            const b = boxes[i];
            if (!b || typeof b.key !== "string") continue;
            const isMaster = !!b.is_master;
            const key = srv.key + "/" + b.key;
            const prev = machineByKey[key];
            const latest = mapSample(b.latest);
            rows.push({
                key,
                boxKey: b.key,
                server: srv.key,
                serverName: typeof snap.server_hostname === "string" && snap.server_hostname ? snap.server_hostname : displayName,
                id: b.key,
                name: isMaster ? snap.server_hostname || b.name || b.key : b.name || b.key,
                kind: isMaster ? "server" : "machine",
                isMaster,
                status: typeof b.status === "string" ? b.status : "offline",
                state: typeof b.state === "string" ? b.state : "active",
                cores: typeof b.cores === "number" ? b.cores : prev ? prev.cores : undefined,
                ramBytes: typeof b.ram_bytes === "number" ? b.ram_bytes : undefined,
                maxSlots: typeof b.max_slots === "number" ? b.max_slots : undefined,
                os: b.os || (prev ? prev.os : undefined),
                arch: b.arch || (prev ? prev.arch : undefined),
                version: b.worker_version || (prev ? prev.version : undefined),
                latest,
                history: mapHistory(b.history),
                size: boxSizeOf(b),
                needsClean: Boolean(b.needs_clean),
                claims: normalizeClaims(b, snap.generated_at_ms || Date.now()),
                activeTasks: Array.isArray(b.active_tasks) ? b.active_tasks : [],
                checkouts: Array.isArray(b.checkouts) ? b.checkouts : [],
                error: typeof b.last_error === "string" && b.last_error.length > 0 ? b.last_error : undefined,
                rpcBacked: true,
            });
        }
        return rows;
    }

    async function runShellProbe(serverKey, cwd) {
        const body = cwd ? { command: PROBE_SCRIPT, cwd } : { command: PROBE_SCRIPT };
        const created = await Server.RequestAsync("POST", "/api/shell", body, { server: serverKey });
        if (!created.ok) {
            throw new Error(errorMessage(created, "HTTP " + created.status));
        }
        const payload = created.json && (created.json.data || created.json);
        const id = payload && payload.id;
        if (!id) throw new Error("Missing shell id");

        try {
            let status = payload.status;
            const deadline = Date.now() + SHELL_TIMEOUT_MS;
            while (status === "running") {
                if (!alive()) return null;
                if (Date.now() >= deadline) throw new Error("Probe timed out");
                await task.wait(SHELL_POLL_SEC);
                if (!alive()) return null;
                const info = await Server.RequestAsync(
                    "GET",
                    "/api/shell/" + Server.EncodeUri(id),
                    null,
                    { server: serverKey },
                );
                if (!info.ok) throw new Error(errorMessage(info, "HTTP " + info.status));
                const d = info.json && (info.json.data || info.json);
                status = d && d.status;
            }

            let output = "";
            let cursor = 0;
            for (let page = 0; page < 16; page++) {
                if (!alive()) return null;
                const res = await Server.RequestAsync(
                    "GET",
                    "/api/shell/" + Server.EncodeUri(id) + "/output?cursor=" + cursor,
                    null,
                    { server: serverKey },
                );
                if (!res.ok) throw new Error(errorMessage(res, "HTTP " + res.status));
                const d = res.json && (res.json.data || res.json);
                if (!d || typeof d.output !== "string") break;
                output += d.output;
                if (typeof d.cursor !== "number" || d.cursor <= cursor || (typeof d.size === "number" && d.cursor >= d.size)) {
                    break;
                }
                cursor = d.cursor;
            }
            return output;
        } finally {
            if (id) {
                Server.RequestAsync("DELETE", "/api/shell/" + Server.EncodeUri(id), null, { server: serverKey }).catch(() => {});
            }
        }
    }

    async function probeOne(machine) {
        if (inFlight[machine.key]) return;
        inFlight[machine.key] = true;
        const isMachine = machine.kind === "machine";
        try {
            const cwd = isMachine ? machine.id + ":~" : undefined;
            const text = await runShellProbe(machine.server, cwd);
            if (text === null || !alive()) return;
            const parsed = parseProbe(text);
            const at = Date.now();
            let cpu = parsed.cpuPercent;
            if (cpu === undefined && parsed.cpuActive !== undefined && parsed.cpuTotal !== undefined) {
                const curTicks = { at, active: parsed.cpuActive, total: parsed.cpuTotal };
                cpu = cpuPercent(baselines[machine.key], curTicks);
                baselines[machine.key] = curTicks;
            }
            const sample = {
                at,
                cpu,
                load1: parsed.load1,
                load5: parsed.load5,
                load15: parsed.load15,
                memUsed: parsed.memUsed,
                memTotal: parsed.memTotal,
                pressure: parsed.pressure,
            };
            const list = history[machine.key] ? history[machine.key].slice() : [];
            list.push(sample);
            if (list.length > HISTORY_LIMIT) {
                list.splice(0, list.length - HISTORY_LIMIT);
            }
            history[machine.key] = list;
            updateMachine(machine.key, {
                os: parsed.os || machine.os,
                arch: parsed.arch || machine.arch,
                cores: parsed.cores !== undefined ? parsed.cores : machine.cores,
                uptime: parsed.uptime !== undefined ? parsed.uptime : machine.uptime,
                latest: sample,
                error: undefined,
            });
            changed.Fire();
        } catch (err) {
            if (!alive()) return;
            const msg = err && err.message ? err.message : String(err);
            updateMachine(machine.key, { error: shortError(msg, isMachine) });
            changed.Fire();
        } finally {
            delete inFlight[machine.key];
        }
    }

    /** The direct path: GET /api/experimental/machine (or /device on 404), then one shell probe per online box. */
    async function pollServerDirect(srv) {
        if (!serverHostnames[srv.key] && (!srv.name || isTunnelName(srv.name) || srv.name.indexOf("://") !== -1)) {
            try {
                const info = await Server.RequestAsync("GET", "/api/info", null, { server: srv.key });
                const h = info.ok && info.json && (info.json.hostname || (info.json.data && info.json.data.hostname));
                if (typeof h === "string" && h.length > 0) {
                    serverHostnames[srv.key] = h;
                }
            } catch (_err) {
                // Keep fallback name.
            }
        }
        const displayName = serverDisplayName(srv);
        const rows = [];
        const localKey = srv.key + "/local";
        const prevLocal = machineByKey[localKey];
        rows.push({
            key: localKey,
            boxKey: "local",
            server: srv.key,
            serverName: displayName,
            id: "local",
            name: displayName,
            kind: "server",
            isMaster: false,
            status: "online",
            os: prevLocal ? prevLocal.os : undefined,
            arch: prevLocal ? prevLocal.arch : undefined,
            cores: prevLocal ? prevLocal.cores : undefined,
            uptime: prevLocal ? prevLocal.uptime : undefined,
            latest: prevLocal ? prevLocal.latest : undefined,
            error: prevLocal ? prevLocal.error : undefined,
            rpcBacked: false,
        });

        try {
            // Pass an explicit timeout so Rune routes GET through plugin_request
            // and preserves HTTP 404 instead of collapsing it to status 0.
            const opts = { server: srv.key, timeout: LIST_TIMEOUT_SEC };
            let res = await Server.RequestAsync("GET", "/api/experimental/machine", null, opts);
            // Newer servers replaced the machine routes with the unified device list.
            const fromDevices = (!res || !res.ok) && isNotFoundResponse(res);
            if (fromDevices) {
                res = await Server.RequestAsync("GET", "/api/experimental/device", null, opts);
            }
            if (res && res.ok && res.json) {
                const listed = normalizePairedMachines(res.json, fromDevices);
                for (let i = 0; i < listed.length; i++) {
                    const item = listed[i];
                    const st = item.status;
                    const stType = st.type;
                    const key = srv.key + "/" + item.id;
                    const prev = machineByKey[key];
                    rows.push({
                        key,
                        boxKey: item.id,
                        server: srv.key,
                        serverName: displayName,
                        id: item.id,
                        name: item.id,
                        kind: "machine",
                        isMaster: false,
                        status: stType,
                        os: st.os || (prev ? prev.os : undefined),
                        arch: st.arch || (prev ? prev.arch : undefined),
                        cores: prev ? prev.cores : undefined,
                        uptime: prev ? prev.uptime : undefined,
                        version: st.version || (prev ? prev.version : undefined),
                        latest: prev ? prev.latest : undefined,
                        error: stType === "online" && prev ? prev.error : undefined,
                        rpcBacked: false,
                    });
                }
            }
        } catch (_err) {
            // If machines/devices flag is off or listing fails, still probe the server itself.
        }
        return rows;
    }

    /** The rows already on screen for one server, kept when a transient RPC read fails. */
    function previousServerRows(srv) {
        const rows = [];
        for (let i = 0; i < machines.length; i++) {
            const m = machines[i];
            if (m && m.server === srv.key && m.rpcBacked === true) rows.push(m);
        }
        return rows;
    }

    /** True when a server key is still in the ready list the poll started with. */
    function serverStillReady(ready, key) {
        for (let i = 0; i < ready.length; i++) {
            if (ready[i].key === key) return true;
        }
        return false;
    }

    async function pollServer(srv) {
        const snap = await fetchSnapshot(srv);
        if (snap) return rpcRows(srv, snap);
        // A transient failure must not drop the SQLite rows (and the SSH workers only they list).
        if (rpcBacked[srv.key] === true) {
            const known = previousServerRows(srv);
            if (known.length > 0) return known;
        }
        return pollServerDirect(srv);
    }

    async function pollAll() {
        if (!alive()) return;
        const allServers = Servers.List() || [];
        const ready = [];
        for (let i = 0; i < allServers.length; i++) {
            const s = allServers[i];
            if (s && s.state === "ready") ready.push(s);
        }

        // The server plugin already samples SQLite-backed fleets around the clock, so the closed
        // dialog leaves those servers alone. Opening the dialog (or an rpc.boxes.changed event)
        // triggers a refresh, and while it is open they poll every interval for live sparklines.
        const forced = pollForced;
        pollForced = false;
        const live = Dialog.IsOpen("main") || forced;
        const polled = [];
        const retained = [];
        for (let i = 0; i < ready.length; i++) {
            const s = ready[i];
            if (!live && rpcBacked[s.key] === true) retained.push(s);
            else polled.push(s);
        }

        // Forget servers that are no longer ready.
        const rpcKeys = Object.keys(rpcBacked);
        for (let i = 0; i < rpcKeys.length; i++) {
            let found = false;
            for (let j = 0; j < ready.length; j++) {
                if (ready[j].key === rpcKeys[i]) {
                    found = true;
                    break;
                }
            }
            if (!found) delete rpcBacked[rpcKeys[i]];
        }

        if (polled.length === 0) {
            // Nothing to read with the dialog closed: keep the rows as they are, but drop the
            // rows of any server that went away.
            let orphaned = false;
            for (let i = 0; i < machines.length; i++) {
                if (!serverStillReady(ready, machines[i].server)) {
                    orphaned = true;
                    break;
                }
            }
            if (orphaned) {
                const kept = [];
                const keptMap = {};
                for (let i = 0; i < machines.length; i++) {
                    const m = machines[i];
                    if (!serverStillReady(ready, m.server)) continue;
                    kept.push(m);
                    keptMap[m.key] = m;
                }
                machines = kept;
                machineByKey = keptMap;
                sparklines.prune(keptMap);
                changed.Fire();
            }
            return;
        }

        activePolls += 1;
        changed.Fire();
        try {
            const perServer = await Promise.all(polled.map((s) => pollServer(s)));
            if (!alive()) return;

            const nextList = [];
            const nextMap = {};
            // Rows of the servers the closed dialog did not poll stay as they were.
            for (let i = 0; i < retained.length; i++) {
                const rows = previousServerRows(retained[i]);
                for (let j = 0; j < rows.length; j++) {
                    nextList.push(rows[j]);
                    nextMap[rows[j].key] = rows[j];
                }
            }
            for (let i = 0; i < perServer.length; i++) {
                const rows = perServer[i];
                for (let j = 0; j < rows.length; j++) {
                    nextList.push(rows[j]);
                    nextMap[rows[j].key] = rows[j];
                }
            }
            machines = nextList;
            machineByKey = nextMap;

            // Prune history, baselines and sparkline images for removed (or now SQLite-backed) machines.
            const hKeys = Object.keys(history);
            for (let i = 0; i < hKeys.length; i++) {
                const row = nextMap[hKeys[i]];
                if (!row || row.rpcBacked) delete history[hKeys[i]];
            }
            const bKeys = Object.keys(baselines);
            for (let i = 0; i < bKeys.length; i++) {
                const row = nextMap[bKeys[i]];
                if (!row || row.rpcBacked) delete baselines[bKeys[i]];
            }
            sparklines.prune(nextMap);
            changed.Fire();

            const probes = [];
            for (let i = 0; i < nextList.length; i++) {
                const row = nextList[i];
                if (!row.rpcBacked && row.status === "online") {
                    probes.push(probeOne(row));
                }
            }
            await Promise.all(probes);
        } finally {
            activePolls = Math.max(0, activePolls - 1);
            if (activePolls === 0) lastPollAt = Date.now();
            if (alive()) changed.Fire();
        }
    }

    async function runPolls() {
        do {
            pollAgain = false;
            await pollAll();
        } while (pollAgain && alive());
    }

    function triggerRefresh() {
        if (!alive()) return;
        if (pollBusy) {
            pollAgain = true;
            return;
        }
        task.spawn(async () => {
            pollBusy = true;
            try {
                await runPolls();
            } finally {
                pollBusy = false;
            }
        });
    }

    /** Asks the server plugin to refresh its SQLite rows, then re-reads the snapshot. */
    function refreshServerRpc(serverKey) {
        task.spawn(async () => {
            try {
                await rpcPost(serverKey, RPC_REFRESH, {});
            } catch (_err) {
                // The snapshot below still reports whatever the server knows.
            }
            triggerRefresh();
        });
    }

    function activeServerKey() {
        return resolveSelectedServer(Servers.List() || []);
    }

    function releaseTask(m, taskId) {
        task.spawn(async () => {
            try {
                await rpcPost(m.server, RPC_RELEASE, { task_id: taskId, status: "cancelled" });
            } catch (_err) {
                // Refresh either way: the server may already have released it.
            }
            triggerRefresh();
        });
    }

    function toggleDrain(m) {
        task.spawn(async () => {
            try {
                await rpcPost(m.server, RPC_DRAIN, {
                    key: m.boxKey,
                    state: m.state === "draining" ? "active" : "draining",
                });
            } catch (_err) {
                // Refresh either way.
            }
            triggerRefresh();
        });
    }

    function scanRepos(m) {
        task.spawn(async () => {
            try {
                await rpcPost(m.server, RPC_REFRESH, { box: m.boxKey, repos: true });
            } catch (_err) {
                // Refresh either way.
            }
            triggerRefresh();
        });
    }

    loopHandle = task.spawn(async () => {
        while (alive()) {
            if (!pollBusy) {
                pollBusy = true;
                try {
                    await runPolls();
                } finally {
                    pollBusy = false;
                }
            }
            if (!alive()) break;
            await task.wait(POLL_INTERVAL_SEC);
        }
    });

    Servers.Changed.Connect(() => {
        triggerRefresh();
    });

    Server.OnEvent(RPC_CHANGED_EVENT, { server: "*" }).Connect(() => {
        // A change is worth one snapshot read even with the dialog closed.
        pollForced = true;
        triggerRefresh();
    });

    function toggleDialog() {
        if (Dialog.IsOpen("main")) {
            Dialog.Close();
        } else {
            if (!selectedServerKey) {
                selectedServerKey = resolveSelectedServer(Servers.List() || []);
            }
            expandedKey = null;
            Dialog.Open("main");
            triggerRefresh();
        }
        changed.Fire();
    }

    ctx.AddTitlebarItem({
        id: "machines",
        show() {
            return {
                label: "Machines",
                title: "Machines",
                icon: "monitor",
                pressed: Dialog.IsOpen("main"),
            };
        },
        run: toggleDialog,
    });

    ctx.AddCommand({
        id: "open",
        title: "Machines",
        description: "View live load across paired machines",
        keywords: "headroom fleet load cpu server worker",
        section: "navigation",
        run: toggleDialog,
    });

    ctx.AddDialog({
        id: "main",
        title: "Machines",
        size: "x-large",
        layer: "standard",
        radius: 12,
        onDismiss() {
            expandedKey = null;
            changed.Fire();
        },
        render(view) {
            const allServers = Servers.List() || [];
            const activeKey = resolveSelectedServer(allServers);
            let activeServer = null;
            const serverOptions = [];
            for (let i = 0; i < allServers.length; i++) {
                const s = allServers[i];
                if (!s) continue;
                if (s.key === activeKey) activeServer = s;
                const baseLabel = serverDisplayName(s);
                const label = s.state === "ready" ? baseLabel : baseLabel + " (" + s.state + ")";
                serverOptions.push({ value: s.key, label });
            }

            const visible = [];
            for (let i = 0; i < machines.length; i++) {
                if (activeKey && machines[i].server === activeKey) {
                    visible.push(machines[i]);
                }
            }

            const colors = {
                border: Theme.Resolve("border-strong"),
                line: Theme.Resolve("icon-base"),
                dot: Theme.Resolve("accent"),
            };
            const themeKey = (Theme.IsDark() ? "d" : "l") + ":" + themeVersion;

            let top = 1.2;
            let now = lastPollAt || 0;
            for (let i = 0; i < visible.length; i++) {
                const m = visible[i];
                const list = samplesOf(m);
                for (let j = 0; j < list.length; j++) {
                    const v = perCore(list[j], m.cores);
                    if (v !== undefined && v > top) top = v;
                }
                if (m.latest && typeof m.latest.at === "number" && m.latest.at > now) {
                    now = m.latest.at;
                }
            }

            // Prepare SVG image handles before memo so their decode status invalidates the memo when ready.
            const imageIds = {};
            const imgStatuses = [];
            for (let i = 0; i < visible.length; i++) {
                const m = visible[i];
                if (isUp(m.status) && !m.error) {
                    const id = sparklines.get(
                        m.key,
                        samplesOf(m),
                        m.cores,
                        top,
                        now,
                        SPAN_MS,
                        colors,
                        themeKey,
                    );
                    imageIds[m.key] = id;
                    if (id != null) {
                        const st = Images.State(id);
                        imgStatuses.push(st ? st.status : "?");
                    }
                }
            }

            const serverSig = serverOptions.map((o) => o.value + "=" + o.label).join(";");
            const memoKey =
                changed.Version() +
                "|" +
                (activeKey || "") +
                "|" +
                serverSig +
                "|" +
                themeKey +
                "|" +
                (expandedKey || "") +
                "|" +
                imgStatuses.join(",");
            return view.Memo("machines-dialog", memoKey, () => {
                const probed = lastPollAt !== null || machines.length > 0;
                let onlineCount = 0;
                let activeTaskCount = 0;
                for (let i = 0; i < visible.length; i++) {
                    const m = visible[i];
                    if (isUp(m.status)) onlineCount += 1;
                    if (m.rpcBacked && Array.isArray(m.activeTasks)) activeTaskCount += m.activeTasks.length;
                }

                const meta = activeKey && serverMeta[activeKey] ? serverMeta[activeKey] : null;
                const fleet = summarizeFleet(
                    visible,
                    meta
                        ? {
                              freeBySize: meta.freeBySize,
                              waitQueueLen: meta.waitQueueLen,
                              pollStalled: meta.pollStalled,
                              pollStallReason: meta.pollStallReason,
                          }
                        : {},
                );
                let summaryText =
                    fleet.freeSmall +
                    " small free \u00b7 " +
                    fleet.freeLarge +
                    " large free \u00b7 " +
                    fleet.claimedCount +
                    " claimed \u00b7 " +
                    fleet.waitQueueLen +
                    " queued";
                if (fleet.pollStalled) summaryText += " \u00b7 poller stalled";
                const showSummary = visible.length > 0 || (!!activeKey && rpcBacked[activeKey] === true);

                const picker = ui.row(
                    { w: "full", px: 32, pt: 4, pb: 12, gap: 10, align: "center" },
                    [
                        ui.text("Server", { size: 12, weight: "regular", lineHeight: 16, color: "text-muted" }),
                        ui.select({
                            w: 260,
                            value: activeKey || undefined,
                            placeholder: "No servers",
                            disabled: serverOptions.length === 0,
                            options: serverOptions,
                            onChange: view.Handler((ev) => {
                                if (ev && typeof ev.value === "string" && ev.value !== selectedServerKey) {
                                    selectedServerKey = ev.value;
                                    expandedKey = null;
                                    changed.Fire();
                                }
                            }),
                        }),
                    ],
                );

                /** The quiet expanded block: claims, checked-out repos, and worker actions. */
                function detailBlock(m) {
                    const children = [];
                    const claims = Array.isArray(m.claims) ? m.claims : [];
                    children.push(
                        ui.row({ w: "full", gap: 8, align: "center" }, [
                            ui.text("Claims", QUIET_TEXT),
                            ui.text(String(claims.length), { size: 11, weight: "regular", lineHeight: 16, color: "text-faint", tabular: true }),
                        ]),
                    );
                    if (claims.length === 0) {
                        children.push(ui.text("Free \u2014 no active claims", MUTED_TEXT));
                    } else {
                        const shown = Math.min(claims.length, MAX_DETAIL_TASKS);
                        for (let c = 0; c < shown; c++) {
                            const claim = claims[c];
                            if (!claim) continue;
                            const meta = [claim.mode];
                            if (claim.kind) meta.push(claim.kind);
                            meta.push("claimed " + formatDuration(claim.claimedSec));
                            meta.push("idle " + formatDuration(claim.idleSec));
                            if (claim.hung && claim.hungReason) meta.push(claim.hungReason);

                            const titleLine = [
                                ui.text(claim.title, {
                                    size: 13,
                                    weight: "regular",
                                    lineHeight: 18,
                                    grow: 1,
                                    minW: 0,
                                    truncate: true,
                                    color: "text-base",
                                }),
                            ];
                            if (claim.hung) titleLine.push(ui.badge({ text: "Hung" }));

                            const ownerLine = [
                                ui.text(claim.ownerLabel, {
                                    size: 11,
                                    weight: "regular",
                                    lineHeight: 16,
                                    mono: !claim.ownerTitle,
                                    truncate: true,
                                    shrink: true,
                                    color: "text-muted",
                                }),
                            ];
                            if (claim.ownerTitle && claim.ownerSession) {
                                ownerLine.push(
                                    ui.text(shortSessionId(claim.ownerSession), {
                                        size: 11,
                                        weight: "regular",
                                        lineHeight: 16,
                                        mono: true,
                                        color: "text-faint",
                                    }),
                                );
                            }

                            children.push(
                                ui.row({ key: "claim:" + claim.taskId, w: "full", gap: 10, align: "center" }, [
                                    ui.col({ grow: 1, minW: 0, gap: 1, justify: "center" }, [
                                        ui.row({ w: "full", gap: 8, align: "center" }, titleLine),
                                        ui.row(
                                            { w: "full", gap: 6, align: "center" },
                                            ownerLine.concat([
                                                ui.text(meta.join(" \u00b7 "), {
                                                    size: 11,
                                                    weight: "regular",
                                                    lineHeight: 16,
                                                    grow: 1,
                                                    minW: 0,
                                                    truncate: true,
                                                    color: "text-faint",
                                                }),
                                            ]),
                                        ),
                                    ]),
                                    ui.button({
                                        text: "Release",
                                        variant: "ghost",
                                        size: "small",
                                        onPress: view.Handler(() => {
                                            if (claim.taskId) releaseTask(m, claim.taskId);
                                        }),
                                    }),
                                ]),
                            );
                        }
                        if (claims.length > shown) {
                            children.push(ui.text("+" + (claims.length - shown) + " more", QUIET_TEXT));
                        }
                    }

                    const repos = Array.isArray(m.checkouts) ? m.checkouts : [];
                    children.push(
                        ui.box(Object.assign({ key: "detail-sep:" + m.key, w: "full", pt: 2 }, ROW_LINE)),
                    );
                    children.push(
                        ui.row({ w: "full", gap: 8, align: "center" }, [
                            ui.text("Repos", QUIET_TEXT),
                            ui.text(String(repos.length), { size: 11, weight: "regular", lineHeight: 16, color: "text-faint", tabular: true }),
                        ]),
                    );
                    if (repos.length === 0) {
                        children.push(ui.text("No repos indexed yet", MUTED_TEXT));
                    } else {
                        const shown = Math.min(repos.length, MAX_DETAIL_REPOS);
                        for (let r = 0; r < shown; r++) {
                            const co = repos[r];
                            if (!co) continue;
                            const slug = typeof co.repo_slug === "string" && co.repo_slug ? co.repo_slug : "unknown";
                            const sha = typeof co.head_sha === "string" ? co.head_sha.slice(0, 7) : "";
                            const dirty = co.dirty === 1 || co.dirty === true;
                            children.push(
                                ui.row({ key: "repo:" + slug + ":" + r, w: "full", gap: 10, align: "center" }, [
                                    ui.text(slug + (dirty ? " *" : ""), {
                                        size: 12,
                                        weight: "regular",
                                        lineHeight: 16,
                                        grow: 1,
                                        minW: 0,
                                        truncate: true,
                                        color: "text-base",
                                    }),
                                    ui.text(sha || "\u2014", {
                                        size: 11,
                                        weight: "regular",
                                        lineHeight: 16,
                                        mono: true,
                                        tabular: true,
                                        color: "text-faint",
                                    }),
                                    ui.text(typeof co.branch === "string" && co.branch ? co.branch : "detached", {
                                        w: 116,
                                        shrink: true,
                                        size: 11,
                                        weight: "regular",
                                        lineHeight: 16,
                                        truncate: true,
                                        color: "text-faint",
                                    }),
                                    ui.text(typeof co.path === "string" ? co.path : "", {
                                        w: 200,
                                        shrink: true,
                                        size: 11,
                                        weight: "regular",
                                        lineHeight: 16,
                                        truncate: true,
                                        color: "text-muted",
                                    }),
                                ]),
                            );
                        }
                        if (repos.length > shown) {
                            children.push(ui.text("+" + (repos.length - shown) + " more", QUIET_TEXT));
                        }
                    }

                    if (!m.isMaster) {
                        children.push(
                            ui.row({ w: "full", gap: 8, align: "center" }, [
                                ui.button({
                                    text: m.state === "draining" ? "Resume" : "Drain",
                                    variant: "ghost",
                                    size: "small",
                                    onPress: view.Handler(() => toggleDrain(m)),
                                }),
                                ui.button({
                                    text: "Scan repos",
                                    variant: "ghost",
                                    size: "small",
                                    onPress: view.Handler(() => scanRepos(m)),
                                }),
                            ]),
                        );
                    }

                    return ui.col(
                        {
                            key: "detail:" + m.key,
                            w: "full",
                            fill: "surface-1",
                            radius: 6,
                            px: 16,
                            py: 12,
                            my: 6,
                            gap: 10,
                        },
                        children,
                    );
                }

                let body;
                if (activeServer && activeServer.state !== "ready") {
                    body = ui.col({ w: "full", grow: 1, minH: 0, center: true }, [
                        ui.text("Server is " + activeServer.state, { size: 13, color: "text-muted" }),
                    ]);
                } else if (!probed && visible.length === 0) {
                    body = ui.col({ w: "full", grow: 1, minH: 0, center: true }, [ui.loader({})]);
                } else if (visible.length === 0) {
                    body = ui.col({ w: "full", grow: 1, minH: 0, center: true }, [
                        ui.text("No machines", { size: 13, color: "text-muted" }),
                    ]);
                } else {
                    const rows = [];
                    for (let i = 0; i < visible.length; i++) {
                        const m = visible[i];
                        const up = isUp(m.status);
                        const loadVal = perCore(m.latest, m.cores);
                        const subtitle = subtitleFor(m);
                        const expanded = m.rpcBacked && expandedKey === m.key;

                        const claims = Array.isArray(m.claims) ? m.claims : [];
                        const nameChildren = [
                            ui.text(m.name, {
                                size: 14,
                                weight: "regular",
                                lineHeight: 20,
                                grow: 1,
                                minW: 0,
                                truncate: true,
                                color: up ? "text-base" : "text-faint",
                            }),
                        ];
                        if (m.isMaster) {
                            nameChildren.push(ui.badge({ text: "Server" }));
                        } else if (m.rpcBacked) {
                            nameChildren.push(ui.badge({ text: m.size === "large" ? "large" : "small" }));
                            nameChildren.push(
                                ui.badge({
                                    text: claims.length > 0 ? "Claimed" : m.needsClean ? "Cleaning" : "Free",
                                }),
                            );
                            let claimHung = false;
                            for (let c = 0; c < claims.length; c++) {
                                if (claims[c] && claims[c].hung) {
                                    claimHung = true;
                                    break;
                                }
                            }
                            if (claimHung) nameChildren.push(ui.badge({ text: "Hung" }));
                        }
                        const leftChildren = [ui.row({ w: "full", gap: 8, align: "center" }, nameChildren)];
                        if (claims.length > 0) {
                            const more = claims.length > 1 ? " (+" + (claims.length - 1) + " more)" : "";
                            leftChildren.push(
                                ui.text(claimInlineSummary(claims[0]) + more, {
                                    key: "claim-line:" + m.key,
                                    size: 12,
                                    weight: "regular",
                                    lineHeight: 16,
                                    color: "text-muted",
                                    truncate: true,
                                }),
                            );
                        }
                        if (subtitle) {
                            leftChildren.push(ui.text(subtitle, Object.assign({ key: "sub:" + m.key }, SUBTITLE_TEXT)));
                        }

                        let middle;
                        // An error always replaces the sparkline (which is never drawn with one),
                        // so the middle cell is never blank.
                        if (m.error) {
                            middle = ui.box({ w: GRAPH_WIDTH, shrink: false, help: m.error }, [
                                ui.text(m.error, {
                                    size: 12,
                                    lineHeight: 16,
                                    color: "text-muted",
                                    truncate: true,
                                }),
                            ]);
                        } else if (up && imageIds[m.key] != null) {
                            middle = ui.image({
                                image: imageIds[m.key],
                                w: GRAPH_WIDTH,
                                h: GRAPH_HEIGHT,
                                fit: "contain",
                            });
                        } else {
                            middle = ui.box({ w: GRAPH_WIDTH, h: GRAPH_HEIGHT, shrink: false });
                        }

                        const right = up
                            ? ui.text(loadVal !== undefined ? loadVal.toFixed(2) + "\u00d7" : "\u2013", NOW_TEXT)
                            : ui.text(statusLabel(m.status), {
                                  size: 12,
                                  lineHeight: 16,
                                  color: "text-muted",
                                  textAlign: "end",
                              });

                        /** @type {any} */
                        const rowProps = {
                            key: "row:" + m.key,
                            w: "full",
                            h: claims.length > 0 ? 74 : subtitle ? 64 : 60,
                            gap: 24,
                            align: "center",
                        };
                        if (m.rpcBacked) {
                            rowProps.cursor = "pointer";
                            rowProps.hover = "surface-hover";
                            rowProps.onPress = view.Handler(() => {
                                expandedKey = expandedKey === m.key ? null : m.key;
                                changed.Fire();
                            });
                        }

                        rows.push(
                            ui.row(rowProps, [
                                ui.col({ grow: 1, minW: 0, gap: 1, justify: "center" }, leftChildren),
                                middle,
                                ui.box({ w: 84, shrink: false, align: "end", justify: "center" }, [right]),
                            ]),
                        );
                        if (expanded) {
                            rows.push(detailBlock(m));
                        }
                        if (i < visible.length - 1) {
                            rows.push(ui.box(Object.assign({ key: "sep:" + m.key }, ROW_LINE)));
                        }
                    }

                    const sourceLabel = activeKey && rpcBacked[activeKey] === true ? "SQLite" : "direct";
                    const footerCount = onlineCount + " of " + visible.length + " online";
                    const footerRight = [ui.text(footerCount, { size: 11, lineHeight: 16, color: "text-faint", tabular: true })];
                    if (activeTaskCount > 0) {
                        footerRight.push(
                            ui.text("\u00b7 " + activeTaskCount + " active", {
                                size: 11,
                                lineHeight: 16,
                                color: "text-faint",
                                tabular: true,
                            }),
                        );
                    }
                    footerRight.push(
                        ui.text(sourceLabel, { size: 11, lineHeight: 16, color: "text-faint" }),
                    );

                    body = ui.col({ w: "full", grow: 1, minH: 0, px: 32, pt: 8, pb: 16 }, [
                        ui.row({ w: "full", gap: 24, pb: 10, align: "center" }, [
                            ui.box({ grow: 1, minW: 0 }, [ui.text("Machine", COL_HEAD_TEXT)]),
                            ui.box({ w: GRAPH_WIDTH, shrink: false }, [ui.text("Past 60 min", COL_HEAD_TEXT)]),
                            ui.box({ w: 84, shrink: false, align: "end" }, [
                                ui.text("Now", { size: 12, weight: "regular", lineHeight: 16, color: "text-muted", textAlign: "end" }),
                            ]),
                        ]),
                        ui.box(HEADER_LINE),
                        ui.col({ w: "full", grow: 1, minH: 0, scrollY: true }, rows),
                        ui.row({ w: "full", pt: 16, align: "center", justify: "between" }, [
                            ui.row({ gap: 8, align: "center" }, [
                                dashedLegend(),
                                ui.text("1\u00d7 capacity", { size: 11, lineHeight: 16, color: "text-faint" }),
                            ]),
                            ui.row({ gap: 8, align: "center" }, footerRight),
                        ]),
                    ]);
                }

                const children = [
                    ui.dialogHeader({
                        title: "Machines",
                        description: "Load per core \u00b7 Last hour",
                        wrapTitle: false,
                    }),
                    picker,
                ];
                if (showSummary) {
                    children.push(
                        ui.row({ w: "full", px: 32, pt: 0, pb: 10, gap: 10, align: "center" }, [
                            ui.text(summaryText, {
                                size: 11,
                                weight: "regular",
                                lineHeight: 16,
                                color: "text-muted",
                                tabular: true,
                                truncate: true,
                            }),
                        ]),
                    );
                }
                children.push(body);
                children.push(ui.box(ROW_LINE));
                children.push(
                    ui.row({ w: "full", px: 24, py: 12, gap: 8, align: "center", justify: "end" }, [
                        ui.button({
                            text: "Refresh",
                            variant: "ghost",
                            size: "normal",
                            loading: activePolls > 0,
                            onPress: view.Handler(() => {
                                const key = activeServerKey();
                                if (key && rpcBacked[key] === true) {
                                    refreshServerRpc(key);
                                } else {
                                    triggerRefresh();
                                }
                            }),
                        }),
                        ui.button({
                            text: "Close",
                            variant: "contrast",
                            size: "normal",
                            onPress: view.Handler(() => {
                                Dialog.Close();
                                changed.Fire();
                            }),
                        }),
                    ]),
                );
                return ui.col({ w: "full", h: "full", fill: "bg-base" }, children);
            });
        },
    });

    ctx.Disposing.Connect(() => {
        disposed = true;
        if (loopHandle) {
            task.cancel(loopHandle);
            loopHandle = null;
        }
        sparklines.clear();
    });
});
