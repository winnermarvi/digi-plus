const COLORS = { U: "#3a9d5d", D: "#d64545", Z: "#e8a317", ".": "#c9ced4" };

async function getJson(url) {
    const res = await fetch(url);
    const data = await res.json();
    if (!res.ok) throw new Error(data.error || res.statusText);
    return data;
}

function el(tag, text, cls) {
    const node = document.createElement(tag);
    node.textContent = text;           // textContent: never inject data as HTML
    if (cls) node.className = cls;
    return node;
}

function fillTable(id, rows) {
    const body = document.querySelector(`#${id} tbody`);
    body.replaceChildren();
    if (!rows.length) {
        const td = el("td", "None", "note"); td.colSpan = 6;
        const tr = document.createElement("tr"); tr.append(td); body.append(tr);
        return;
    }
    for (const cells of rows) {
        const tr = document.createElement("tr");
        for (const c of cells) tr.append(c instanceof Node ? c : el("td", c));
        body.append(tr);
    }
}
const td = (node) => { const t = document.createElement("td"); t.append(node); return t; };

function renderSummary(s, perf) {
    const items = [
        ["Clean readings", s.clean_readings.toLocaleString()],
        ["Traffic", s.total_traffic_gb.toLocaleString() + " GB"],
        ["Unplanned incidents", `${s.unplanned_incidents} of ${s.incidents_total}`],
        ["Mean PRB", s.mean_prb_pct === null ? "n/a" : s.mean_prb_pct + " %"],
        ["Sleeping suspects", s.sleeping_cells.length],
        ["Pipeline", `${perf.rows_per_second.toLocaleString()} rows/s, ${perf.workers} worker(s)`],
    ];
    const box = document.getElementById("summary");
    box.replaceChildren(...items.map(([label, value]) => {
        const card = el("div", "", "card");
        card.append(el("b", value), el("span", label));
        return card;
    }));
}

function renderIncidents(items) {
    fillTable("incidents", items.map(i => [
        i.site, i.cells.join(", "), i.start.replace("T", " "), i.end.replace("T", " "), i.intervals,
        td(el("span", i.planned ? "planned " + i.ticket : "unplanned", "tag " + (i.planned ? "planned" : "unplanned"))),
    ]));
}

function renderSleeping(items) {
    const rows = [];
    for (const s of items) for (const r of s.runs) {
        rows.push([s.cell, r.start.replace("T", " "), r.end.replace("T", " "), r.intervals,
        r.yesterday_avg_mb + " MB", r.today_mb + " MB (avail " + r.avail_sec + "s)"]);
    }
    fillTable("sleeping", rows);
}

function renderHeatmap(h) {
    const canvas = document.getElementById("heatmap");
    if (!h.rows.length) return;
    const cols = h.rows[0].length, px = 2;
    canvas.width = cols * px; canvas.height = h.rows.length;
    const ctx = canvas.getContext("2d");
    h.rows.forEach((row, y) => {
        for (let x = 0; x < cols; x++) { ctx.fillStyle = COLORS[row[x]]; ctx.fillRect(x * px, y, px, 1); }
    });
    const start = Date.parse(h.start), hover = document.getElementById("hover");
    canvas.onmousemove = (e) => {
        const r = canvas.getBoundingClientRect();
        const x = Math.floor((e.clientX - r.left) / r.width * cols);
        const y = Math.floor((e.clientY - r.top) / r.height * h.rows.length);
        if (x < 0 || y < 0 || y >= h.rows.length || x >= cols) return;
        const when = new Date(start + x * h.slot_minutes * 60000).toISOString().slice(0, 16).replace("T", " ");
        const state = { U: "up", D: "DOWN", Z: "SLEEPING suspect", ".": "no row" }[h.rows[y][x]];
        hover.textContent = `${h.cells[y]} at ${when} UTC: ${state}`;
    };
}

async function main() {
    try {
        const [sum, inc, sleep, heat] = await Promise.all([
            getJson("/api/summary"), getJson("/api/incidents"), getJson("/api/sleeping"), getJson("/api/heatmap")]);
        renderSummary(sum.summary, sum.pipeline.perf);
        renderIncidents(inc.items);
        renderSleeping(sleep.items);
        renderHeatmap(heat.heatmap);
    } catch (err) {
        const box = document.getElementById("error");
        box.textContent = "Could not load data: " + err.message;
        box.hidden = false;
    }
}
main();