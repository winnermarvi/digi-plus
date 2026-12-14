const COLORS = { U: "#3a9d5d", D: "#d64545", Z: "#e8a317", ".": "#cfd4da" };
const STATE_NAME = { U: "up", D: "DOWN", Z: "sleeping suspect", ".": "no row" };
const state = { incidents: [], filter: "all", heat: null, selected: null };

// ---------- helpers ----------
async function getJson(url) {
    const res = await fetch(url);
    const data = await res.json();
    if (!res.ok) throw new Error(data.error || res.statusText);
    return data;
}

function h(tag, attrs, ...children) {         // tiny element builder; text goes in as textContent, never HTML
    const node = document.createElement(tag);
    for (const [k, v] of Object.entries(attrs || {})) {
        if (k === "class") node.className = v; else node.setAttribute(k, v);
    }
    node.append(...children.filter(c => c !== null && c !== undefined));
    return node;
}

const fmt = (iso) => `${iso.slice(8, 10)}/${iso.slice(5, 7)} ${iso.slice(11, 16)}`;
const num = (n) => Number(n).toLocaleString();

// ---------- overview ----------
function renderOverview(sum, pipeline) {
    const perf = pipeline.perf;
    const mode = perf.mode === "late merge"
        ? `Last run: merged the late file (${num(pipeline.stats.rows_read)} rows) into the saved clean readings. The main feed was not read again.`
        : `Last run: streamed the full feed with ${perf.workers} worker(s) at ${num(perf.rows_per_second)} rows/s.`;
    document.getElementById("runinfo").textContent = mode;
    const cards = [
        [num(sum.clean_readings), "Clean readings"],
        [num(sum.total_traffic_gb) + " GB", "Total traffic"],
        [`${sum.unplanned_incidents} of ${sum.incidents_total}`, "Unplanned incidents"],
        [sum.mean_prb_pct === null ? "n/a" : sum.mean_prb_pct + " %", "Mean PRB"],
        [sum.sleeping_cells.length, "Sleeping-cell suspects"],
    ];
    document.getElementById("cards").replaceChildren(
        ...cards.map(([value, label]) => h("div", { class: "card" }, h("b", {}, String(value)), h("span", {}, label))));
}

// ---------- how it works ----------
function renderHow(sum, pipeline) {
    const { perf, stats } = pipeline;
    const rejected = Object.entries(stats).filter(([k]) => k.startsWith("rejected")).reduce((a, [, v]) => a + v, 0);
    const steps = [
        ["Stream the feed", `${perf.workers} worker(s), ${num(perf.rows_per_second)} rows/s`,
            "Reads the CSV line by line and sends each site to one worker, so a site's three cells stay together.", "pipeline/ingestion.py"],
        ["Validate each row", `${num(rejected)} rejected`,
            "Checks columns, numbers, timestamp and ranges. Bad rows get a counted reason instead of crashing the run.", "pipeline/validation.py"],
        ["Remove duplicates (R1)", `${num(stats.duplicates_seen || 0)} duplicates seen`,
            "Keeps one reading per cell and interval. The highest ingest_seq wins, however late it arrived.", "pipeline/processing.py"],
        ["Measure traffic (R3)", `${num(sum.total_traffic_gb)} GB`,
            "Walks each cell in time order. Volume is this counter minus the previous one; a lower counter means a restart.", "pipeline/processing.py"],
        ["Find incidents (R4 to R6)", `${sum.incidents_total} found, ${sum.unplanned_incidents} unplanned`,
            "Down means avail_sec is 0. Three in a row is an incident, overlapping ones on a site merge, and a window decides planned.", "pipeline/detection.py"],
        ["Find sleeping cells", `${sum.sleeping_cells.length} suspects`,
            "Available, silent for 30+ minutes, but busy at the same time yesterday. Always-quiet cells are excluded.", "pipeline/detection.py"],
        ["Serve and show", "4 JSON endpoints",
            "Flask serves results.json. Every response carries handover_ref NOC-1047. This page draws it.", "api/main.py, frontend/"],
    ];
    document.getElementById("flow").replaceChildren(...steps.map(([title, value, text, file]) =>
        h("li", {}, h("strong", {}, title), h("div", { class: "num" }, value), h("p", {}, text), h("code", {}, file))));

    const decisions = [
        ["The dictionary was wrong", "It says BRAVO sends PRB as a 0 to 1 ratio. The data shows CHARLIE does (maximum 0.995). CHARLIE is scaled by 100; the data wins."],
        ["Time zones", "Readings are UTC but maintenance windows are IST (+05:30), so windows are converted before checking planned work."],
        ["A missing row is not down", "Only avail_sec = 0 counts as down. A gap breaks a run of down intervals instead of extending it."],
        ["Late rows need no re-read", "Clean readings are kept per cell, so a late file is merged on its own and traffic is recomputed for the neighbouring readings."],
        ["Why not pandas", "The feed must be streamed, not loaded whole. Plain loops and dictionaries are also easy to explain line by line."],
        ["Change request", "The incident threshold is one constant, MIN_DOWN_RUN = 3, so the rule change was a one-line edit."],
    ];
    document.getElementById("decisions").replaceChildren(...decisions.map(([t, p]) =>
        h("div", {}, h("b", {}, t), h("p", {}, p))));
}

// ---------- incidents ----------
function renderChips() {
    const planned = state.incidents.filter(i => i.planned).length;
    const options = [["all", `All (${state.incidents.length})`], ["unplanned", `Unplanned (${state.incidents.length - planned})`], ["planned", `Planned (${planned})`]];
    document.getElementById("chips").replaceChildren(...options.map(([key, label]) => {
        const chip = h("button", { class: "chip", type: "button", "aria-pressed": String(state.filter === key) }, label);
        chip.onclick = () => { state.filter = key; renderChips(); renderIncidents(); };
        return chip;
    }));
}

function renderIncidents() {
    const body = document.querySelector("#incident-table tbody");
    const rows = state.incidents.filter(i => state.filter === "all" || (state.filter === "planned") === i.planned);
    if (!rows.length) {
        const td = h("td", { colspan: "6" }, "No incidents in this view.");
        body.replaceChildren(h("tr", {}, td));
        return;
    }
    body.replaceChildren(...rows.map(i => {
        const tag = h("span", { class: "tag " + (i.planned ? "planned" : "unplanned") }, i.planned ? "planned " + i.ticket : "unplanned");
        const tr = h("tr", { class: "click" + (state.selected === i ? " active" : "") },
            h("td", {}, i.site), h("td", {}, i.cells.join(", ")), h("td", {}, fmt(i.start)), h("td", {}, fmt(i.end)),
            h("td", {}, `${i.intervals * 5} min`), h("td", {}, tag));
        tr.onclick = () => { state.selected = i; highlight(i); renderIncidents(); document.getElementById("map").scrollIntoView(); };
        return tr;
    }));
}

// ---------- heatmap ----------
const slotOf = (iso) => Math.round((Date.parse(iso) - Date.parse(state.heat.start)) / 300000);

function highlight(incident) {
    const heat = state.heat, box = document.getElementById("selbox");
    const cols = heat.rows[0].length;
    const idx = incident.cells.map(c => heat.cells.indexOf(c)).filter(i => i >= 0);
    if (!idx.length) { box.hidden = true; return; }
    const first = Math.min(...idx), last = Math.max(...idx);
    const x0 = slotOf(incident.start), x1 = slotOf(incident.end);
    box.style.left = (x0 / cols * 100) + "%";
    box.style.width = ((x1 - x0) / cols * 100) + "%";
    box.style.top = (first / heat.rows.length * 100) + "%";
    box.style.height = ((last - first + 1) / heat.rows.length * 100) + "%";
    box.hidden = false;
}

function drawRow(ctx, row, y, px, height) {
    for (let x = 0; x < row.length; x++) { ctx.fillStyle = COLORS[row[x]]; ctx.fillRect(x * px, y, px, height); }
}

function renderHeatmap(heat) {
    state.heat = heat;
    const canvas = document.getElementById("heatmap");
    if (!heat.rows.length) return;
    const cols = heat.rows[0].length, px = 2;
    canvas.width = cols * px; canvas.height = heat.rows.length;
    const ctx = canvas.getContext("2d");
    heat.rows.forEach((row, y) => drawRow(ctx, row, y, px, 1));

    const axis = document.getElementById("axis"), start = Date.parse(heat.start);
    axis.replaceChildren(...[...Array(Math.ceil(cols / 72)).keys()].map(k => {
        const when = new Date(start + k * 72 * 300000).toISOString();
        const label = h("span", {}, `${when.slice(8, 10)}/${when.slice(5, 7)} ${when.slice(11, 16)}`);
        label.style.left = (k * 72 / cols * 100) + "%";
        return label;
    }));

    const hover = document.getElementById("hover");
    canvas.onmousemove = (e) => {
        const r = canvas.getBoundingClientRect();
        const x = Math.floor((e.clientX - r.left) / r.width * cols), y = Math.floor((e.clientY - r.top) / r.height * heat.rows.length);
        if (x < 0 || y < 0 || x >= cols || y >= heat.rows.length) return;
        hover.textContent = `${heat.cells[y]}  ${fmt(new Date(start + x * 300000).toISOString())} UTC: ${STATE_NAME[heat.rows[y][x]]}`;
    };
    canvas.onmouseleave = () => { hover.textContent = "Hover the map for cell and time"; };
}

// ---------- sleeping cells ----------
function renderSuspects(items) {
    const box = document.getElementById("suspects");
    if (!items.length) { box.replaceChildren(h("p", { class: "note" }, "No sleeping-cell suspects.")); return; }
    box.replaceChildren(...items.map(s => {
        const strip = h("canvas", { width: "576", height: "1" });
        const row = state.heat && state.heat.rows[state.heat.cells.indexOf(s.cell)];
        if (row) { strip.width = row.length; drawRow(strip.getContext("2d"), row, 0, 1, 1); }
        const runs = s.runs.map(r => h("p", {}, "Silent ", h("b", {}, `${fmt(r.start)} to ${fmt(r.end)} UTC`),
            ` (${r.intervals} intervals, ${r.intervals * 5} min). Same time yesterday it carried `,
            h("b", {}, `${r.yesterday_avg_mb} MB`), ` per interval; today ${r.today_mb} MB while reporting ${r.avail_sec} s available.`));
        return h("div", { class: "suspect" }, h("h4", {}, s.cell), ...runs, strip,
            h("div", { class: "strip-labels" }, h("span", {}, "day 1"), h("span", {}, "day 2")));
    }));
}

// ---------- start ----------
async function main() {
    try {
        const [sum, inc, sleep, heat] = await Promise.all([
            getJson("/api/summary"), getJson("/api/incidents"), getJson("/api/sleeping"), getJson("/api/heatmap")]);
        document.getElementById("ref").textContent = "handover_ref " + sum.handover_ref;
        state.incidents = inc.items;
        renderOverview(sum.summary, sum.pipeline);
        renderHow(sum.summary, sum.pipeline);
        renderChips(); renderIncidents();
        renderHeatmap(heat.heatmap);
        renderSuspects(sleep.items);
    } catch (err) {
        const box = document.getElementById("error");
        box.textContent = "Could not load data: " + err.message;
        box.hidden = false;
    }
}
main();