const { perCore } = require("./parse");

const WIDTH = 248;
const HEIGHT = 32;
const PAD = 3;
// Rasterize at 2x for crisp Retina rendering inside a 248x32 pt ui.image box.
const SCALE = 2;

function safeColor(color, fallback) {
    if (typeof color === "string" && color.length > 0) return color;
    return fallback;
}

/**
 * Builds the Astra A1 inline sparkline SVG: dotted 1x capacity line, thin rounded trace, accent end dot.
 */
function buildSparklineSvg(samples, cores, top, now, spanMs, colors) {
    const borderColor = safeColor(colors.border, "#a3a3a3");
    const lineColor = safeColor(colors.line, "#171717");
    const dotColor = safeColor(colors.dot, "#3b82f6");

    const yOf = (value) => PAD + (1 - value / top) * (HEIGHT - PAD * 2);
    const yCap = yOf(1).toFixed(1);

    const pts = [];
    for (let i = 0; i < samples.length; i++) {
        const s = samples[i];
        const v = perCore(s, cores);
        if (v === undefined) continue;
        const frac = spanMs > 0 ? Math.max(0, Math.min(1, 1 - (now - s.at) / spanMs)) : 1;
        const x = PAD + frac * (WIDTH - PAD * 2);
        pts.push([x, yOf(v)]);
    }

    let trace = "";
    if (pts.length > 0) {
        if (pts.length >= 2) {
            const parts = [];
            for (let i = 0; i < pts.length; i++) {
                parts.push((i === 0 ? "M" : "L") + pts[i][0].toFixed(1) + "," + pts[i][1].toFixed(1));
            }
            trace += '<path d="' + parts.join("") + '" fill="none" stroke="' + lineColor + '" stroke-width="1.25" stroke-linejoin="round" stroke-linecap="round"/>';
        }
        const last = pts[pts.length - 1];
        trace += '<circle cx="' + last[0].toFixed(1) + '" cy="' + last[1].toFixed(1) + '" r="2.5" fill="' + dotColor + '"/>';
    }

    return (
        '<svg xmlns="http://www.w3.org/2000/svg" width="' +
        WIDTH * SCALE +
        '" height="' +
        HEIGHT * SCALE +
        '" viewBox="0 0 ' +
        WIDTH +
        " " +
        HEIGHT +
        '">' +
        '<path d="M' +
        PAD +
        " " +
        yCap +
        "H" +
        (WIDTH - PAD) +
        '" fill="none" stroke="' +
        borderColor +
        '" stroke-width="1" stroke-dasharray="2 4"/>' +
        trace +
        "</svg>"
    );
}

/**
 * Caches one decoded ImageId per machine key and releases old ones when data or theme changes.
 */
function createSparklineCache(Images) {
    /** @type {Record<string, { sig: string, id: any }>} */
    const entries = {};

    function get(key, samples, cores, top, now, spanMs, colors, themeKey) {
        const lastAt = samples.length > 0 ? samples[samples.length - 1].at : 0;
        const sig =
            themeKey +
            "|" +
            samples.length +
            "|" +
            lastAt +
            "|" +
            (cores || 0) +
            "|" +
            top.toFixed(3) +
            "|" +
            now;
        const existing = entries[key];
        if (existing && existing.sig === sig) return existing.id;

        const svg = buildSparklineSvg(samples, cores, top, now, spanMs, colors);
        const id = Images.FromSvg(svg);
        if (existing && existing.id != null) {
            Images.Release(existing.id);
        }
        entries[key] = { sig, id };
        return id;
    }

    function prune(activeKeys) {
        const keys = Object.keys(entries);
        for (let i = 0; i < keys.length; i++) {
            const k = keys[i];
            if (!activeKeys[k]) {
                if (entries[k].id != null) Images.Release(entries[k].id);
                delete entries[k];
            }
        }
    }

    function clear() {
        const keys = Object.keys(entries);
        for (let i = 0; i < keys.length; i++) {
            const k = keys[i];
            if (entries[k].id != null) Images.Release(entries[k].id);
            delete entries[k];
        }
    }

    return { get, prune, clear };
}

module.exports = { WIDTH, HEIGHT, buildSparklineSvg, createSparklineCache };
